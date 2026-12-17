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

package tikv

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/config/retry"
	tikverr "github.com/tikv/client-go/v2/error"
	"github.com/tikv/client-go/v2/internal/mockstore/mocktikv"
	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/client-go/v2/oracle/oracles"
	"github.com/tikv/client-go/v2/testutils"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/util/async"
	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/clients/gc"
	"github.com/tikv/pd/client/constants"
	"github.com/tikv/pd/client/pkg/caller"
	sd "github.com/tikv/pd/client/servicediscovery"
)

type mockKeyspacePD struct {
	pd.Client
	discovery    sd.ServiceDiscovery
	ksByName     map[string]*keyspacepb.KeyspaceMeta
	gcStateCalls *atomic.Int32
	txnSafePoint *atomic.Uint64
	gcStateErr   *atomic.Pointer[error]
}

func (m *mockKeyspacePD) Close() {}

func (m *mockKeyspacePD) WithCallerComponent(c caller.Component) pd.Client {
	return &mockKeyspacePD{
		Client:       m.Client.WithCallerComponent(c),
		discovery:    m.discovery,
		ksByName:     m.ksByName,
		gcStateCalls: m.gcStateCalls,
		txnSafePoint: m.txnSafePoint,
		gcStateErr:   m.gcStateErr,
	}
}

func (m *mockKeyspacePD) GetServiceDiscovery() sd.ServiceDiscovery { return m.discovery }

func (m *mockKeyspacePD) LoadKeyspace(_ context.Context, name string) (*keyspacepb.KeyspaceMeta, error) {
	if meta, ok := m.ksByName[name]; ok {
		return meta, nil
	}
	return nil, fmt.Errorf("keyspace %s not found", name)
}

func (m *mockKeyspacePD) GetGCStatesClient(_ uint32) gc.GCStatesClient {
	return &mockGCStatesClient{
		calls:        m.gcStateCalls,
		txnSafePoint: m.txnSafePoint,
		gcStateErr:   m.gcStateErr,
	}
}

type mockGCStatesClient struct {
	gc.GCStatesClient
	calls        *atomic.Int32
	txnSafePoint *atomic.Uint64
	gcStateErr   *atomic.Pointer[error]
}

func (c *mockGCStatesClient) GetGCState(_ context.Context, _ ...gc.GCStatesAPIOption) (gc.GCState, error) {
	c.calls.Add(1)
	if c.gcStateErr != nil {
		if ep := c.gcStateErr.Load(); ep != nil && *ep != nil {
			return gc.GCState{}, *ep
		}
	}
	return gc.GCState{
		TxnSafePoint: c.txnSafePoint.Load(),
	}, nil
}

type nonClosingClient struct {
	Client
}

func (nonClosingClient) Close() error { return nil }

func (c nonClosingClient) SendRequestAsync(ctx context.Context, addr string, req *tikvrpc.Request, cb async.Callback[*tikvrpc.Response]) {
	c.Client.SendRequestAsync(ctx, addr, req, cb)
}

func TestSharedClusterZeroGoroutinesPerKeyspace(t *testing.T) {
	rpcCli, cluster, rawPD, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	defer rawPD.Close()
	defer func() { _ = rpcCli.Close() }()

	mocktikv.BootstrapWithSingleStore(cluster)

	sharedOracle, err := oracles.NewPdOracle(rawPD, &oracles.PDOracleOptions{
		UpdateInterval: defaultOracleUpdateInterval,
	})
	require.NoError(t, err)
	defer sharedOracle.Close()

	sharedRC := NewSharedRegionCache(rawPD, rpcCli)
	defer sharedRC.Close()

	sharedSafeTS := NewSharedSafeTSCache(rawPD, nil, rpcCli, sharedRC)
	defer sharedSafeTS.Close()

	sharedSafeTS.setMinSafeTS(oracle.GlobalTxnScope, 123456)

	const numKeyspaces = 10
	ksByName := make(map[string]*keyspacepb.KeyspaceMeta, numKeyspaces)
	for i := 0; i < numKeyspaces; i++ {
		name := fmt.Sprintf("ks_%d", i)
		ksByName[name] = &keyspacepb.KeyspaceMeta{
			Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: uint32(100 + i)},
			Name:     name,
			State:    keyspacepb.KeyspaceState_ENABLED,
		}
	}

	var gcCalls atomic.Int32
	var txnSP atomic.Uint64
	txnSP.Store(1000)

	// Settle baseline goroutine count after shared cluster primitives are started.
	runtime.GC()
	time.Sleep(50 * time.Millisecond)
	beforeG := runtime.NumGoroutine()

	stores := make([]*KVStore, 0, numKeyspaces)
	for i := 0; i < numKeyspaces; i++ {
		name := fmt.Sprintf("ks_%d", i)
		ksPD := &mockKeyspacePD{
			Client:       rawPD,
			ksByName:     ksByName,
			gcStateCalls: &gcCalls,
			txnSafePoint: &txnSP,
		}
		codecPD, err := NewCodecPDClientWithKeyspace(ModeTxn, ksPD, name)
		require.NoError(t, err)

		s, err := NewKVStore(
			"test-"+name,
			codecPD,
			NewMockSafePointKV(),
			nonClosingClient{Client: rpcCli},
			WithSharedRegionCache(sharedRC),
			WithSharedOracle(sharedOracle),
			WithSharedSafeTS(sharedSafeTS),
			WithLazyTxnSafePoint(),
		)
		require.NoError(t, err)
		stores = append(stores, s)
	}

	runtime.GC()
	time.Sleep(50 * time.Millisecond)
	afterG := runtime.NumGoroutine()
	// Without sharing, 10 KVStores spawn 80 background goroutines (8/store).
	// With sharing + lazy safePoint, per-KVStore goroutines must be 0 (allow tiny runtime jitter).
	require.LessOrEqual(t, afterG-beforeG, 2,
		"expected ~0 goroutines added for %d shared KVStores (before=%d, after=%d)",
		numKeyspaces, beforeG, afterG)

	// Verify shared oracle, shared safeTS, and shared regionCache delegation.
	require.Equal(t, sharedOracle, stores[0].GetOracle())
	require.Equal(t, uint64(123456), stores[0].GetMinSafeTS(oracle.GlobalTxnScope))
	require.Equal(t, uint64(123456), stores[numKeyspaces-1].GetMinSafeTS(oracle.GlobalTxnScope))

	bo := retry.NewBackofferWithVars(context.Background(), 5000, nil)
	loc0, err := stores[0].GetRegionCache().LocateKey(bo, []byte("k1"))
	require.NoError(t, err)
	loc9, err := stores[numKeyspaces-1].GetRegionCache().LocateKey(bo, []byte("k1"))
	require.NoError(t, err)
	require.Equal(t, loc0.Region, loc9.Region)

	// Verify lazy TxnSafePoint refresh in CheckVisibility coalesces via singleflight.
	initialCalls := gcCalls.Load()
	require.Equal(t, int32(numKeyspaces), initialCalls)
	txnSP.Store(5000)
	// Force store[0]'s cached txnSafePoint to appear stale (> pollTxnSafePointInterval).
	stores[0].UpdateTxnSafePointCache(1000, time.Now().Add(-(pollTxnSafePointInterval + time.Second)))

	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			require.NoError(t, stores[0].CheckVisibility(6000))
		}()
	}
	wg.Wait()
	require.Greater(t, gcCalls.Load(), initialCalls, "stale lazy CheckVisibility must refresh txnSafePoint")

	err = stores[0].CheckVisibility(4000)
	var gcErr *tikverr.ErrTxnAbortedByGC
	require.ErrorAs(t, err, &gcErr)
	require.Equal(t, uint64(5000), gcErr.TxnSafePoint)

	// Closing half the stores leaves shared resources alive for remaining stores.
	for i := 0; i < numKeyspaces/2; i++ {
		require.NoError(t, stores[i].Close())
	}
	require.False(t, sharedRC.IsBackgroundRunnerClosed())

	ts, err := stores[numKeyspaces-1].CurrentTimestamp(oracle.GlobalTxnScope)
	require.NoError(t, err)
	require.Greater(t, ts, uint64(0))
	locAfter, err := stores[numKeyspaces-1].GetRegionCache().LocateKey(bo, []byte("k2"))
	require.NoError(t, err)
	require.Equal(t, loc0.Region, locAfter.Region)

	// Close remaining stores.
	for i := numKeyspaces / 2; i < numKeyspaces; i++ {
		require.NoError(t, stores[i].Close())
	}
}

func TestSharedClusterLazyTxnSafePointDegradation(t *testing.T) {
	rpcCli, cluster, rawPD, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	defer rawPD.Close()
	defer func() { _ = rpcCli.Close() }()
	mocktikv.BootstrapWithSingleStore(cluster)

	sharedOracle, err := oracles.NewPdOracle(rawPD, &oracles.PDOracleOptions{
		UpdateInterval: defaultOracleUpdateInterval,
	})
	require.NoError(t, err)
	defer sharedOracle.Close()

	sharedRC := NewSharedRegionCache(rawPD, rpcCli)
	defer sharedRC.Close()
	sharedSafeTS := NewSharedSafeTSCache(rawPD, nil, rpcCli, sharedRC)
	defer sharedSafeTS.Close()

	var gcCalls atomic.Int32
	var txnSP atomic.Uint64
	var gcErr atomic.Pointer[error]
	txnSP.Store(2000)

	ksByName := map[string]*keyspacepb.KeyspaceMeta{
		"ks_lazy": {
			Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 501},
			Name:     "ks_lazy",
			State:    keyspacepb.KeyspaceState_ENABLED,
		},
	}
	ksPD := &mockKeyspacePD{
		Client:       rawPD,
		ksByName:     ksByName,
		gcStateCalls: &gcCalls,
		txnSafePoint: &txnSP,
		gcStateErr:   &gcErr,
	}
	codecPD, err := NewCodecPDClientWithKeyspace(ModeTxn, ksPD, "ks_lazy")
	require.NoError(t, err)

	s, err := NewKVStore(
		"test-lazy-sp",
		codecPD,
		NewMockSafePointKV(),
		nonClosingClient{Client: rpcCli},
		WithSharedRegionCache(sharedRC),
		WithSharedOracle(sharedOracle),
		WithSharedSafeTS(sharedSafeTS),
		WithLazyTxnSafePoint(),
	)
	require.NoError(t, err)
	defer func() { require.NoError(t, s.Close()) }()
	require.Equal(t, int32(1), gcCalls.Load())

	// 1. Fresh cache triggers zero extra PD calls.
	require.NoError(t, s.CheckVisibility(3000))
	require.Equal(t, int32(1), gcCalls.Load())

	// 2. Transient PD outage while cache is 15s old (< GcStateCacheInterval - bound):
	// must degrade gracefully using cached safePoint and rate-limit retries.
	pdErr := fmt.Errorf("pd temporarily unavailable")
	gcErr.Store(&pdErr)
	s.UpdateTxnSafePointCache(2000, time.Now().Add(-(pollTxnSafePointInterval + 5*time.Second)))
	for i := 0; i < 10; i++ {
		require.NoError(t, s.CheckVisibility(3000))
	}
	require.Equal(t, int32(2), gcCalls.Load(), "failed lazy refresh must respect quick-repeat cooldown")

	// 3. Sustained PD outage beyond GcStateCacheInterval must return ErrPDServerTimeout.
	s.UpdateTxnSafePointCache(2000, time.Now().Add(-(GcStateCacheInterval + time.Second)))
	err = s.CheckVisibility(3000)
	require.Error(t, err)
	require.Contains(t, err.Error(), "start timestamp may fall behind safe point")

	// 4. After PD recovers and cooldown passes, CheckVisibility refreshes and enforces new safePoint.
	gcErr.Store(nil)
	txnSP.Store(4000)
	s.lastLazyRefreshFailNano.Store(0)
	require.NoError(t, s.CheckVisibility(5000))
	err = s.CheckVisibility(3000)
	var aborted *tikverr.ErrTxnAbortedByGC
	require.ErrorAs(t, err, &aborted)
	require.Equal(t, uint64(4000), aborted.TxnSafePoint)
}

type mockGroupDiscovery struct {
	sd.ServiceDiscovery
	groupID uint32
}

func (d mockGroupDiscovery) GetKeyspaceGroupID() uint32 { return d.groupID }

func TestSharedClusterOracleKeyspaceGroup(t *testing.T) {
	rpc, cluster, rawPD, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	defer rawPD.Close()
	defer rpc.Close()
	mocktikv.BootstrapWithSingleStore(cluster)
	sharedOracle := oracles.NewLocalOracle()
	defer sharedOracle.Close()

	for _, tc := range []struct {
		name, group string
		discovery   sd.ServiceDiscovery
		wantErr     string
	}{
		{"empty", "", nil, ""},
		{"zero", "0", nil, ""},
		{"different", "1", nil, "shared oracle"},
		{"malformed", "abc", nil, "abc"},
		{"overflow", "4294967296", nil, "4294967296"},
		{"matching discovery", "1", mockGroupDiscovery{groupID: 1}, ""},
		{"different discovery", "", mockGroupDiscovery{groupID: 1}, "shared oracle"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ksPD := &mockKeyspacePD{
				Client:    rawPD,
				discovery: tc.discovery,
				ksByName: map[string]*keyspacepb.KeyspaceMeta{
					"foo": {
						Name:     "foo",
						Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 42},
						Config:   map[string]string{constants.TSOKeyspaceGroupIDKey: tc.group},
					},
				},
				gcStateCalls: new(atomic.Int32),
				txnSafePoint: new(atomic.Uint64),
			}
			codecPD, err := NewCodecPDClientWithKeyspace(ModeTxn, ksPD, "foo")
			require.NoError(t, err)
			store, err := NewKVStore("test-foo", codecPD, NewMockSafePointKV(),
				nonClosingClient{rpc}, WithSharedOracle(sharedOracle))
			if store != nil {
				defer func() { require.NoError(t, store.Close()) }()
			}
			if tc.wantErr != "" {
				require.ErrorContains(t, err, constants.TSOKeyspaceGroupIDKey)
				require.ErrorContains(t, err, tc.wantErr)
				require.Nil(t, store)
				return
			}
			require.NoError(t, err)
			require.Same(t, sharedOracle, store.GetOracle())
		})
	}
}
