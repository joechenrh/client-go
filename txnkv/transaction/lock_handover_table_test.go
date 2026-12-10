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
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	tikverr "github.com/tikv/client-go/v2/error"
	"github.com/tikv/client-go/v2/kv"
)

func (txn *KVTxn) HandoverForTest() *LockHandoverTable { return txn.handoverTable }

func (t *LockHandoverTable) ActiveCount() int {
	n := 0
	for i := range t.shards {
		s := &t.shards[i]
		s.Lock()
		n += len(s.entries)
		s.Unlock()
	}
	return n
}

func (t *LockHandoverTable) WaiterCount() int {
	n := 0
	for i := range t.shards {
		s := &t.shards[i]
		s.Lock()
		for _, e := range s.entries {
			n += len(e.waiters)
		}
		s.Unlock()
	}
	return n
}

func TestLockHandoverWaiters(t *testing.T) {
	table := new(LockHandoverTable)
	ctx := context.Background()
	wait := kv.NewLockCtx(1, kv.LockAlwaysWait, time.Now())
	first, err := table.acquire(ctx, wait, &handoverOwner{startTS: 1}, "key", true, nil)
	require.NoError(t, err)
	again, err := table.acquire(ctx, wait, &handoverOwner{startTS: 1}, "key", true, nil)
	require.NoError(t, err)
	again.release()
	bypass, err := table.acquire(ctx, wait, &handoverOwner{startTS: 2}, "key", false, nil)
	require.NoError(t, err)
	require.Nil(t, bypass)
	var waiters []chan *handoverLease
	for i := range 3 {
		got := make(chan *handoverLease, 1)
		go func() {
			lease, _ := table.acquire(ctx, wait, &handoverOwner{startTS: uint64(i + 2)}, "key", true, nil)
			got <- lease
		}()
		require.Eventually(t, func() bool { return table.WaiterCount() == i+1 }, time.Second, time.Millisecond)
		waiters = append(waiters, got)
	}
	first.release()
	for _, got := range waiters {
		select {
		case l := <-got:
			l.release()
		case <-time.After(time.Second):
			t.Fatal("FIFO waiter did not acquire lock")
		}
	}
	require.Zero(t, table.ActiveCount())
}

func TestLockHandoverInterrupted(t *testing.T) {
	table := new(LockHandoverTable)
	blocker, err := table.acquire(context.Background(), kv.NewLockCtx(1, kv.LockAlwaysWait, time.Now()), &handoverOwner{startTS: 1}, "b", true, nil)
	require.NoError(t, err)
	for _, mode := range []string{"cancel", "timeout", "kill"} {
		t.Run(mode, func(t *testing.T) {
			txn := newTestTxn(t, 2)
			txn.handoverTable = table
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			ms := kv.LockAlwaysWait
			if mode == "timeout" {
				ms = 100
			}
			l := kv.NewLockCtx(2, ms, time.Now())
			var signal uint32
			l.Killed = &signal
			result := make(chan error, 1)
			go func() { result <- txn.acquireLocalLocks(ctx, l, [][]byte{[]byte("a"), []byte("b")}) }()
			require.Eventually(t, func() bool { return table.WaiterCount() == 1 }, time.Second, time.Millisecond)
			switch mode {
			case "cancel":
				cancel()
				require.ErrorIs(t, <-result, context.Canceled)
			case "kill":
				atomic.StoreUint32(&signal, 1)
				var interrupted tikverr.ErrQueryInterruptedWithSignal
				require.ErrorAs(t, <-result, &interrupted)
			case "timeout":
				require.ErrorIs(t, <-result, tikverr.ErrLockWaitTimeout)
			}
			require.Equal(t, 1, table.ActiveCount())
			require.Zero(t, table.WaiterCount())
			txn.close()
		})
	}
	blocker.release()
	require.Zero(t, table.ActiveCount())
}
