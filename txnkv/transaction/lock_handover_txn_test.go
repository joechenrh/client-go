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

package transaction_test

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/config"
	"github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/testutils"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/txnkv/transaction"
)

// The mock TiKV falls back from both fast commit protocols. Model their
// responses and keep each remote lock until its commit or rollback RPC.
type handoverTestClient struct {
	tikv.Client
	mu                    sync.Mutex
	owners                map[string]uint64
	locks, onePC, commits int
	failPrewrite          bool
	delayedCommitKey      string
	cleanupStarted        chan *tikvrpc.Request
	allowCleanup          chan struct{}
}

func (c *handoverTestClient) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	if (req.Type == tikvrpc.CmdPessimisticRollback || req.Type == tikvrpc.CmdBatchRollback || req.Type == tikvrpc.CmdCommit) && c.cleanupStarted != nil &&
		(c.delayedCommitKey == "" || (req.Type == tikvrpc.CmdCommit && string(req.Commit().Keys[0]) == c.delayedCommitKey)) {
		select {
		case c.cleanupStarted <- req:
		default:
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.allowCleanup:
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	switch req.Type {
	case tikvrpc.CmdPessimisticLock:
		l := req.PessimisticLock()
		for _, m := range l.Mutations {
			k := string(m.Key)
			if owner := c.owners[k]; owner != 0 && owner != l.StartVersion {
				return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{Errors: []*kvrpcpb.KeyError{{Abort: "overlapping lock RPC"}}}}, nil
			}
			c.owners[k] = l.StartVersion
			c.locks++
		}
		return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticLockResponse{}}, nil
	case tikvrpc.CmdPrewrite:
		p := req.Prewrite()
		if c.failPrewrite {
			return &tikvrpc.Response{Resp: &kvrpcpb.PrewriteResponse{Errors: []*kvrpcpb.KeyError{{Abort: "prewrite failed"}}}}, nil
		}
		if p.TryOnePc {
			for _, m := range p.Mutations {
				delete(c.owners, string(m.Key))
			}
			c.onePC++
			return &tikvrpc.Response{Resp: &kvrpcpb.PrewriteResponse{OnePcCommitTs: p.MinCommitTs}}, nil
		}
		return &tikvrpc.Response{Resp: &kvrpcpb.PrewriteResponse{MinCommitTs: p.MinCommitTs}}, nil
	case tikvrpc.CmdCommit:
		for _, key := range req.Commit().Keys {
			delete(c.owners, string(key))
		}
		c.commits++
		return &tikvrpc.Response{Resp: &kvrpcpb.CommitResponse{}}, nil
	case tikvrpc.CmdPessimisticRollback:
		for _, key := range req.PessimisticRollback().Keys {
			delete(c.owners, string(key))
		}
		return &tikvrpc.Response{Resp: &kvrpcpb.PessimisticRollbackResponse{}}, nil
	case tikvrpc.CmdBatchRollback:
		for _, key := range req.BatchRollback().Keys {
			delete(c.owners, string(key))
		}
		return &tikvrpc.Response{Resp: &kvrpcpb.BatchRollbackResponse{}}, nil
	}
	return c.Client.SendRequest(ctx, addr, req, timeout)
}

func handoverStore(t *testing.T, c *handoverTestClient) *tikv.KVStore {
	t.Cleanup(config.UpdateGlobal(func(conf *config.Config) { conf.EnableLockHandover = true }))
	base, cluster, pd, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	testutils.BootstrapWithMultiRegions(cluster, []byte("m"), []byte("t"))
	store, err := tikv.NewTestTiKVStore(base, pd, func(base tikv.Client) tikv.Client { c.Client = base; return c }, nil, 0)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close()) })
	return store
}

func TestLockHandoverTransactions(t *testing.T) {
	for _, async := range []bool{false, true} {
		t.Run(fmt.Sprintf("async=%t", async), func(t *testing.T) {
			c := &handoverTestClient{owners: map[string]uint64{}}
			store := handoverStore(t, c)
			probe, err := store.Begin()
			require.NoError(t, err)
			table := probe.HandoverForTest()
			require.NotNil(t, table)
			require.NoError(t, probe.Rollback())
			const threads, rounds = 32, 4
			var bg, workers sync.WaitGroup
			results := make(chan error, threads)
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			for id := range threads {
				workers.Go(func() {
					for step := range rounds {
						txn, err := store.Begin()
						if err != nil {
							results <- err
							return
						}
						txn.SetBackgroundGoroutineLifecycleHooks(transaction.LifecycleHooks{Pre: func() { bg.Add(1) }, Post: bg.Done})
						txn.SetPessimistic(true)
						txn.SetEnable1PC(true)
						txn.SetEnableAsyncCommit(true)
						slot := (id + step) % 4
						keys := [][]byte{[]byte(fmt.Sprintf("a%d", slot))}
						if async {
							keys = append(keys, []byte(fmt.Sprintf("z%d", slot)))
							if id%2 == 1 {
								keys[0], keys[1] = keys[1], keys[0]
							}
						}
						err = txn.LockKeys(ctx, kv.NewLockCtx(txn.StartTS(), 10000, time.Now()), keys...)
						if err != nil {
							_ = txn.Rollback()
							results <- err
							return
						}
						for _, key := range keys {
							if err = txn.Set(key, []byte("value")); err != nil {
								_ = txn.Rollback()
								results <- err
								return
							}
						}
						if err = txn.Commit(ctx); err != nil {
							results <- err
							return
						}
					}
				})
			}
			workers.Wait()
			bg.Wait()
			close(results)
			for err := range results {
				require.NoError(t, err)
			}
			require.Zero(t, table.ActiveCount())
			c.mu.Lock()
			defer c.mu.Unlock()
			require.Empty(t, c.owners)
			if async {
				require.Equal(t, threads*rounds*2, c.commits)
				require.Equal(t, threads*rounds*2, c.locks)
			} else {
				require.Equal(t, threads*rounds, c.onePC)
				require.Equal(t, threads*rounds, c.locks)
			}
		})
	}
}

func TestLockHandoverCleanupTiming(t *testing.T) {
	for _, mode := range []string{"rollback", "async", "failed prewrite"} {
		t.Run(mode, func(t *testing.T) {
			c := &handoverTestClient{owners: map[string]uint64{}, failPrewrite: mode == "failed prewrite", cleanupStarted: make(chan *tikvrpc.Request, 2), allowCleanup: make(chan struct{})}
			store := handoverStore(t, c)
			var unblock sync.Once
			release := func() { unblock.Do(func() { close(c.allowCleanup) }) }
			defer release()
			probe, err := store.Begin()
			require.NoError(t, err)
			table := probe.HandoverForTest()
			require.NotNil(t, table)
			require.NoError(t, probe.Rollback())
			txn, err := store.Begin()
			require.NoError(t, err)
			txn.SetPessimistic(true)
			txn.SetEnable1PC(false)
			txn.SetEnableAsyncCommit(true)
			var bg sync.WaitGroup
			txn.SetBackgroundGoroutineLifecycleHooks(transaction.LifecycleHooks{Pre: func() { bg.Add(1) }, Post: bg.Done})
			ctx := context.Background()
			key := []byte("key")
			require.NoError(t, txn.LockKeys(ctx, kv.NewLockCtx(txn.StartTS(), 5000, time.Now()), key))
			require.NoError(t, txn.Set(key, []byte("value")))
			done := make(chan error, 1)
			go func() {
				if mode == "rollback" {
					done <- txn.Rollback()
				} else {
					done <- txn.Commit(ctx)
				}
			}()
			select {
			case <-c.cleanupStarted:
			case <-time.After(5 * time.Second):
				t.Fatal("expected completion RPC")
			}
			if mode != "rollback" {
				err = <-done
				if mode == "async" {
					require.NoError(t, err)
				} else {
					require.ErrorContains(t, err, "prewrite failed")
				}
			}
			require.Equal(t, 1, table.ActiveCount())
			release()
			if mode == "rollback" {
				require.NoError(t, <-done)
			}
			bg.Wait()
			require.Zero(t, table.ActiveCount())
		})
	}
}
