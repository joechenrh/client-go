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

	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/txnkv/transaction"
)

func TestLockHandoverCommitBatch(t *testing.T) {
	for _, async := range []bool{true, false} {
		t.Run(fmt.Sprintf("async=%t", async), func(t *testing.T) {
			c := &handoverTestClient{owners: map[string]uint64{}, delayedCommitKey: "z", cleanupStarted: make(chan *tikvrpc.Request, 1), allowCleanup: make(chan struct{})}
			store := handoverStore(t, c)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			holder, err := store.Begin()
			require.NoError(t, err)
			holder.SetPessimistic(true)
			holder.SetEnable1PC(false)
			holder.SetEnableAsyncCommit(async)
			var bg sync.WaitGroup
			holder.SetBackgroundGoroutineLifecycleHooks(transaction.LifecycleHooks{Pre: func() { bg.Add(1) }, Post: bg.Done})
			var unblock sync.Once
			release := func() { unblock.Do(func() { close(c.allowCleanup) }) }
			defer func() { release(); bg.Wait() }()

			keys := [][]byte{[]byte("a"), []byte("n"), []byte("z")}
			require.NoError(t, holder.LockKeys(ctx, kv.NewLockCtx(holder.StartTS(), kv.LockAlwaysWait, time.Now()), keys...))
			for _, key := range keys {
				require.NoError(t, holder.Set(key, []byte("value")))
			}
			table := holder.HandoverForTest()
			var workers sync.WaitGroup
			defer func() { cancel(); workers.Wait() }()
			waitOn := func(key []byte) <-chan error {
				txn, err := store.Begin()
				require.NoError(t, err)
				txn.SetPessimistic(true)
				got := make(chan error, 1)
				workers.Go(func() {
					err := txn.LockKeys(ctx, kv.NewLockCtx(txn.StartTS(), kv.LockAlwaysWait, time.Now()), key)
					rollbackErr := txn.Rollback()
					if err == nil {
						err = rollbackErr
					}
					got <- err
				})
				return got
			}
			primary, fast, slow := waitOn(keys[0]), waitOn(keys[1]), waitOn(keys[2])
			require.Eventually(t, func() bool { return table.WaiterCount() == 3 }, time.Second, time.Millisecond)
			require.NoError(t, holder.Commit(ctx))
			select {
			case req := <-c.cleanupStarted:
				require.Equal(t, async, req.Commit().UseAsyncCommit)
			case <-ctx.Done():
				t.Fatal("delayed region did not receive commit")
			}
			for _, waiter := range []<-chan error{primary, fast} {
				select {
				case err := <-waiter:
					require.NoError(t, err)
				case <-ctx.Done():
					t.Fatal("committed region still blocked by delayed region")
				}
			}
			require.Equal(t, 1, table.WaiterCount())
			release()
			require.NoError(t, <-slow)
			bg.Wait()
			require.Zero(t, table.ActiveCount())
		})
	}
}
