// Copyright 2026 TiKV Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package transaction

import (
	"context"
	"runtime"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dgryski/go-farm"
	"github.com/tikv/client-go/v2/config/retry"
	tikverr "github.com/tikv/client-go/v2/error"
	"github.com/tikv/client-go/v2/kv"
)

// LockHandoverTable coordinates exclusive pessimistic locks within one store.
// TiKV still grants every lock and enforces its version and existence checks.
type LockHandoverTable struct{ shards [256]handoverShard }
type handoverShard struct {
	sync.Mutex
	entries map[string]*handoverEntry
}
type handoverEntry struct {
	holder  *handoverOwner
	refs    int
	waiters []*handoverWaiter
}
type handoverWaiter struct {
	owner *handoverOwner
	ready chan struct{}
}

type handoverLease struct {
	shard    *handoverShard
	key      string
	released atomic.Bool
}

func (l *handoverLease) release() {
	if l.released.Swap(true) {
		return
	}
	s := l.shard
	s.Lock()
	defer s.Unlock()
	e := s.entries[l.key]
	e.refs--
	if e.refs != 0 {
		return
	}
	if len(e.waiters) == 0 {
		delete(s.entries, l.key)
		return
	}
	next := e.waiters[0]
	e.waiters[0] = nil
	e.waiters = e.waiters[1:]
	e.holder, e.refs = next.owner, 1
	close(next.ready)
}

func (t *LockHandoverTable) acquire(ctx context.Context, lockCtx *kv.LockCtx, owner *handoverOwner, key string, canWait bool, vars *kv.Variables) (*handoverLease, error) {
	s := &t.shards[byte(farm.Fingerprint64([]byte(key)))]
	s.Lock()
	e := s.entries[key]
	if e == nil {
		if s.entries == nil {
			s.entries = make(map[string]*handoverEntry)
		}
		e = &handoverEntry{holder: owner}
		s.entries[key] = e
	}
	if e.holder.startTS == owner.startTS {
		e.refs++
		s.Unlock()
		return &handoverLease{shard: s, key: key}, nil
	}
	// Waiting locally while holding a remote lock would hide a wait-for edge
	// from TiKV's deadlock detector across statements or coordinators.
	if !canWait && (!e.holder.finishing.Load() || len(e.waiters) != 0) {
		s.Unlock()
		return nil, nil
	}
	w := &handoverWaiter{owner: owner, ready: make(chan struct{})}
	e.waiters = append(e.waiters, w)
	s.Unlock()
	lease := &handoverLease{shard: s, key: key}
	if err := waitForHandover(ctx, lockCtx, w.ready, vars); err != nil {
		s.Lock()
		if i := slices.Index(e.waiters, w); i >= 0 {
			e.waiters = slices.Delete(e.waiters, i, i+1)
			s.Unlock()
		} else {
			s.Unlock()
			lease.release()
		}
		return nil, err
	}
	return lease, nil
}

func waitForHandover(ctx context.Context, l *kv.LockCtx, ready <-chan struct{}, vars *kv.Variables) error {
	var timeout <-chan time.Time
	deadline := l.MaxExecutionDeadline
	if ms := l.LockWaitTime(); ms != kv.LockAlwaysWait {
		waitEnd := l.WaitStartTime.Add(time.Duration(ms) * time.Millisecond)
		if deadline.IsZero() || waitEnd.Before(deadline) {
			deadline = waitEnd
		}
	}
	if !deadline.IsZero() {
		timer := time.NewTimer(time.Until(deadline))
		defer timer.Stop()
		timeout = timer.C
	}
	var checkKill <-chan time.Time
	if l.Killed != nil || (vars != nil && (vars.Killed != nil || vars.KillSignalHandler != nil)) {
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		checkKill = ticker.C
	}
	bo := retry.NewBackofferWithVars(ctx, 0, vars)
	for {
		if err := bo.CheckKilled(); err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if l.Killed != nil {
			if signal := atomic.LoadUint32(l.Killed); signal != 0 {
				return tikverr.ErrQueryInterruptedWithSignal{Signal: signal}
			}
		}
		if err := checkMaxExecutionTimeExceeded(l, time.Now()); err != nil {
			return err
		}
		if !deadline.IsZero() && !time.Now().Before(deadline) {
			return tikverr.ErrLockWaitTimeout
		}
		select {
		case <-ready:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		case <-timeout:
		case <-checkKill:
		}
	}
}

type handoverOwner struct {
	startTS   uint64
	finishing atomic.Bool
	held      heldHandoverLocks
}
type heldHandoverLocks map[string]*handoverLease

// Commit batches share a read-only map. The final cleanup may revisit leases
// that a successful batch has already handed to the next owner.
func (held heldHandoverLocks) releaseKeys(keys [][]byte) {
	if len(held) == 0 {
		return
	}
	for _, key := range keys {
		if lease := held[string(key)]; lease != nil {
			lease.release()
		}
	}
}

func (held heldHandoverLocks) release() {
	for _, lease := range held {
		lease.release()
	}
}

func (txn *KVTxn) acquireLocalLocks(ctx context.Context, l *kv.LockCtx, keys [][]byte) error {
	if txn.handoverTable == nil || l.InShareMode || l.LockWaitTime() <= 0 {
		return nil
	}
	if txn.localLocks == nil {
		txn.localLocks = &handoverOwner{startTS: txn.startTS, held: make(heldHandoverLocks)}
		txn.handoverCleanup = runtime.AddCleanup(txn, func(o *handoverOwner) { o.held.release() }, txn.localLocks)
	}
	var acquired []*handoverLease
	for _, key := range keys {
		k := string(key)
		if txn.localLocks.held[k] != nil {
			continue
		}
		lease, err := txn.handoverTable.acquire(ctx, l, txn.localLocks, k, txn.lockedCnt == 0, txn.vars)
		if err != nil {
			for _, newLease := range acquired {
				delete(txn.localLocks.held, newLease.key)
				newLease.release()
			}
			return err
		}
		if lease != nil {
			txn.localLocks.held[k] = lease
			acquired = append(acquired, lease)
		}
	}
	return nil
}

// Transfer leases to the RPC completion path before publishing work to a
// background goroutine. A subsequent lock attempt owns a distinct lease.
func (txn *KVTxn) takeLocalLocks(keys [][]byte) heldHandoverLocks {
	if txn.localLocks == nil {
		return nil
	}
	held := txn.localLocks.held
	var taken heldHandoverLocks
	for _, key := range keys {
		k := string(key)
		if l := held[k]; l != nil {
			if taken == nil {
				taken = make(heldHandoverLocks)
			}
			taken[k] = l
			delete(held, k)
		}
	}
	return taken
}

func (txn *KVTxn) takeAllLocalLocks() heldHandoverLocks {
	if txn.localLocks == nil {
		return nil
	}
	txn.localLocks.finishing.Store(true)
	held := txn.localLocks.held
	txn.localLocks.held = nil
	return held
}
