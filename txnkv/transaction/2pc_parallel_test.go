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
	"bytes"
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/errorpb"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/testutils"
	"github.com/tikv/client-go/v2/tikv"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/txnkv/transaction"
)

type parallelCommitClient struct {
	tikv.Client
	split, retry bool
	attempts     atomic.Int32
	commits      atomic.Int32
}

func (c *parallelCommitClient) SendRequest(ctx context.Context, addr string, req *tikvrpc.Request, timeout time.Duration) (*tikvrpc.Response, error) {
	switch req.Type {
	case tikvrpc.CmdPrewrite:
		p := req.Prewrite()
		if p.MinCommitTs <= p.StartVersion || p.TryOnePc == c.split || !p.UseAsyncCommit {
			return nil, fmt.Errorf("invalid prewrite mode or timestamp: %v", p)
		}
		if c.attempts.Add(1) == 1 && c.retry {
			return &tikvrpc.Response{Resp: &kvrpcpb.PrewriteResponse{RegionError: &errorpb.Error{RegionNotFound: &errorpb.RegionNotFound{RegionId: req.RegionId}}}}, nil
		}
		if p.TryOnePc {
			return &tikvrpc.Response{Resp: &kvrpcpb.PrewriteResponse{OnePcCommitTs: p.MinCommitTs}}, nil
		}
		if bytes.Equal(p.Mutations[0].Key, p.PrimaryLock) && (len(p.Secondaries) != 1 || string(p.Secondaries[0]) != "z") {
			return nil, fmt.Errorf("invalid recovery keys: %q", p.Secondaries)
		}
		return &tikvrpc.Response{Resp: &kvrpcpb.PrewriteResponse{MinCommitTs: p.MinCommitTs}}, nil
	case tikvrpc.CmdCommit:
		c.commits.Add(1)
		return &tikvrpc.Response{Resp: &kvrpcpb.CommitResponse{}}, nil
	default:
		return c.Client.SendRequest(ctx, addr, req, timeout)
	}
}

func TestParallelCommitProtocols(t *testing.T) {
	for _, tc := range []struct {
		name              string
		split, retry      bool
		attempts, commits int32
	}{
		{"1pc", false, false, 1, 0}, {"async", true, false, 2, 2}, {"region retry", true, true, 3, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			base, cluster, pd, err := testutils.NewMockTiKV("", nil)
			require.NoError(t, err)
			if tc.split {
				testutils.BootstrapWithMultiRegions(cluster, []byte("m"))
			} else {
				testutils.BootstrapWithSingleStore(cluster)
			}
			c := &parallelCommitClient{split: tc.split, retry: tc.retry}
			store, err := tikv.NewTestTiKVStore(base, pd, func(base tikv.Client) tikv.Client { c.Client = base; return c }, nil, 0)
			require.NoError(t, err)
			defer store.Close()
			txn, err := store.Begin()
			require.NoError(t, err)
			txn.SetEnableAsyncCommit(true)
			txn.SetEnable1PC(true)
			txn.SetCausalConsistency(false)
			var workers sync.WaitGroup
			txn.SetBackgroundGoroutineLifecycleHooks(transaction.LifecycleHooks{Pre: func() { workers.Add(1) }, Post: workers.Done})
			for _, key := range []string{"a", "z"} {
				require.NoError(t, txn.Set([]byte(key), []byte("v")))
			}
			require.NoError(t, txn.Commit(context.Background()))
			workers.Wait()
			require.Greater(t, txn.CommitTS(), txn.StartTS())
			require.Equal(t, tc.attempts, c.attempts.Load())
			require.Equal(t, tc.commits, c.commits.Load())
		})
	}
}
