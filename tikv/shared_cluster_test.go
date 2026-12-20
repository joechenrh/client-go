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
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/config/retry"
	tikverr "github.com/tikv/client-go/v2/error"
	"github.com/tikv/client-go/v2/internal/mockstore/mocktikv"
	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/client-go/v2/testutils"
	"github.com/tikv/client-go/v2/tikvrpc"
	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/clients/gc"
	"github.com/tikv/pd/client/constants"
	pdhttp "github.com/tikv/pd/client/http"
	"github.com/tikv/pd/client/pkg/caller"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type mockKeyspacePD struct {
	pd.Client
	ksByName      map[string]*keyspacepb.KeyspaceMeta
	gcStateCalls  *atomic.Int32
	txnSafePoints map[uint32]*atomic.Uint64
	closes        *atomic.Int32
	gcStateErr    *atomic.Pointer[error]
}

func (m *mockKeyspacePD) Close() {
	if m.closes != nil {
		m.closes.Add(1)
		m.Client.Close()
	}
}

func (m *mockKeyspacePD) WithCallerComponent(c caller.Component) pd.Client {
	view := *m
	view.Client = m.Client.WithCallerComponent(c)
	return &view
}

func (m *mockKeyspacePD) LoadKeyspace(_ context.Context, name string) (*keyspacepb.KeyspaceMeta, error) {
	if meta, ok := m.ksByName[name]; ok {
		return meta, nil
	}
	return nil, fmt.Errorf("keyspace %s not found", name)
}

func (m *mockKeyspacePD) GetGCStatesClient(keyspaceID uint32) gc.GCStatesClient {
	return &mockGCStatesClient{
		calls:        m.gcStateCalls,
		txnSafePoint: m.txnSafePoints[keyspaceID],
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

func TestSharedClusterZeroGoroutinesPerKeyspace(t *testing.T) {
	rpcCli, cluster, rawPD, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	mocktikv.BootstrapWithSingleStore(cluster)
	sc, err := NewSharedCluster(rawPD, nil, rpcCli, defaultOracleUpdateInterval)
	require.NoError(t, err)
	defer sc.Close()

	sc.SafeTS().setMinSafeTS(oracle.GlobalTxnScope, 123456)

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
			Client:        rawPD,
			ksByName:      ksByName,
			gcStateCalls:  &gcCalls,
			txnSafePoints: map[uint32]*atomic.Uint64{uint32(100 + i): &txnSP},
		}
		codecPD, err := NewCodecPDClientWithKeyspace(ModeTxn, ksPD, name)
		require.NoError(t, err)

		s, err := sc.OpenKeyspaceStore("test-"+name, codecPD, rpcCli)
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
	require.Same(t, sc.Oracle(), stores[0].GetOracle())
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

	start := make(chan struct{})
	results := make(chan error, 16)
	for range cap(results) {
		go func() { <-start; results <- stores[0].CheckVisibility(6000) }()
	}
	close(start)
	for range cap(results) {
		require.NoError(t, <-results)
	}
	require.Equal(t, initialCalls+1, gcCalls.Load())

	err = stores[0].CheckVisibility(4000)
	var gcErr *tikverr.ErrTxnAbortedByGC
	require.ErrorAs(t, err, &gcErr)
	require.Equal(t, uint64(5000), gcErr.TxnSafePoint)

	// Closing half the stores leaves shared resources alive for remaining stores.
	for i := 0; i < numKeyspaces/2; i++ {
		require.NoError(t, stores[i].Close())
	}
	require.False(t, sc.RegionCache().IsBackgroundRunnerClosed())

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
	mocktikv.BootstrapWithSingleStore(cluster)
	sc, err := NewSharedCluster(rawPD, nil, rpcCli, defaultOracleUpdateInterval)
	require.NoError(t, err)
	defer sc.Close()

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
		Client:        rawPD,
		ksByName:      ksByName,
		gcStateCalls:  &gcCalls,
		txnSafePoints: map[uint32]*atomic.Uint64{501: &txnSP},
		gcStateErr:    &gcErr,
	}
	codecPD, err := NewCodecPDClientWithKeyspace(ModeTxn, ksPD, "ks_lazy")
	require.NoError(t, err)

	s, err := sc.OpenKeyspaceStore("test-lazy-sp", codecPD, rpcCli)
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
	s.lazySafePoint.lastFailureNano.Store(0)
	require.NoError(t, s.CheckVisibility(5000))
	err = s.CheckVisibility(3000)
	var aborted *tikverr.ErrTxnAbortedByGC
	require.ErrorAs(t, err, &aborted)
	require.Equal(t, uint64(4000), aborted.TxnSafePoint)
}

func TestSharedClusterOracleKeyspaceGroup(t *testing.T) {
	rpc, cluster, rawPD, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	mocktikv.BootstrapWithSingleStore(cluster)
	sc, err := NewSharedCluster(rawPD, nil, rpc, defaultOracleUpdateInterval)
	require.NoError(t, err)
	defer sc.Close()

	for _, tc := range []struct {
		name, group string
		wantErr     string
	}{
		{"empty", "", ""},
		{"zero", "0", ""},
		{"malformed", "abc", "abc"},
		{"overflow", "4294967296", "4294967296"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ksPD := &mockKeyspacePD{
				Client: rawPD,
				ksByName: map[string]*keyspacepb.KeyspaceMeta{
					"foo": {
						Name:     "foo",
						Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 42},
						Config:   map[string]string{constants.TSOKeyspaceGroupIDKey: tc.group},
					},
				},
				gcStateCalls:  new(atomic.Int32),
				txnSafePoints: map[uint32]*atomic.Uint64{42: {}},
			}
			codecPD, err := NewCodecPDClientWithKeyspace(ModeTxn, ksPD, "foo")
			require.NoError(t, err)
			store, err := sc.OpenKeyspaceStore("test-foo", codecPD, rpc)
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
			require.Same(t, sc.Oracle(), store.GetOracle())
		})
	}
}

func TestSharedClusterTSOGroups(t *testing.T) {
	rpc, cluster, raw, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	mocktikv.BootstrapWithSingleStore(cluster)
	synctest.Test(t, func(t *testing.T) {
		p := &mockKeyspacePD{
			Client:        raw,
			gcStateCalls:  new(atomic.Int32),
			gcStateErr:    new(atomic.Pointer[error]),
			txnSafePoints: map[uint32]*atomic.Uint64{1: {}, 2: {}, 3: {}},
			ksByName:      map[string]*keyspacepb.KeyspaceMeta{},
		}
		for i, name := range []string{"a", "b", "c"} {
			meta := &keyspacepb.KeyspaceMeta{Name: name, Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: uint32(i + 1)}}
			if i > 0 {
				meta.Config = map[string]string{constants.TSOKeyspaceGroupIDKey: "7"}
			}
			p.ksByName[name] = meta
		}
		sc, err := NewSharedCluster(p, nil, rpc, defaultOracleUpdateInterval)
		require.NoError(t, err)
		defer sc.Close()
		require.Nil(t, sc.Oracle())
		var opens int
		var closes atomic.Int32
		sc.newTSOClient = func(api pd.APIContext) (pd.Client, error) {
			require.Equal(t, pd.V2, api.GetAPIVersion())
			require.Equal(t, "b", api.GetKeyspaceName())
			opens++
			return &mockKeyspacePD{Client: mocktikv.NewPDClient(cluster), closes: &closes}, nil
		}
		open := func(name string) (*KVStore, error) {
			codec, err := NewCodecPDClientWithKeyspace(ModeTxn, p, name)
			require.NoError(t, err)
			return sc.OpenKeyspaceStore(name, codec, rpc)
		}
		a, err := open("a")
		require.NoError(t, err)
		b, err := open("b")
		require.NoError(t, err)
		c, err := open("c")
		require.NoError(t, err)
		require.Equal(t, 1, opens)
		require.Same(t, b.GetOracle(), c.GetOracle())
		require.NotSame(t, a.GetOracle(), b.GetOracle())
		require.Same(t, a.shared.RegionCache(), b.shared.RegionCache())
		require.Same(t, a.shared.RPCClient(), b.shared.RPCClient())
		require.Equal(t, 2, sc.tsoOracles[7].refs)
		require.NoError(t, b.Close())
		require.NoError(t, b.Close())
		require.Equal(t, 1, sc.tsoOracles[7].refs)
		require.Zero(t, closes.Load())
		_, err = c.CurrentTimestamp(oracle.GlobalTxnScope)
		require.NoError(t, err)
		require.NoError(t, c.Close())
		require.NotContains(t, sc.tsoOracles, uint32(7))
		require.Equal(t, int32(1), closes.Load())
		require.NoError(t, a.Close())
		require.Zero(t, sc.tsoOracles[0].refs)
		unavailable := status.Error(codes.Unimplemented, "unsupported")
		p.gcStateErr.Store(&unavailable)
		_, err = open("b")
		require.ErrorContains(t, err, "PD GetGCState API is unavailable")
		require.NotContains(t, sc.tsoOracles, uint32(7))
		require.Equal(t, int32(2), closes.Load())
		require.NoError(t, sc.Close())
		require.Empty(t, sc.tsoOracles)
	})
}

func TestSharedSafeTSInitialRefresh(t *testing.T) {
	rpc, cluster, raw, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	mocktikv.BootstrapWithSingleStore(cluster)
	defer raw.Close()
	defer rpc.Close()
	cache := newSharedRegionCache(raw, rpc)
	defer cache.Close()
	synctest.Test(t, func(t *testing.T) {
		safe := newSharedSafeTSCache(raw, &countedHTTPClient{}, rpc, cache)
		defer safe.Close()
		synctest.Wait()
		require.Equal(t, uint64(1), safe.GetMinSafeTS(oracle.GlobalTxnScope))
	})
}

func TestSharedSafeTSMonotonic(t *testing.T) {
	var cache SharedSafeTSCache
	const scope = oracle.GlobalTxnScope
	cache.setSafeTS(1, 200)
	for _, tc := range []struct{ report, want uint64 }{{100, 100}, {0, 100}, {80, 100}, {250, 200}} {
		cache.setSafeTS(2, tc.report)
		cache.updateMinSafeTS(scope, []uint64{1, 2})
		require.Equal(t, tc.want, cache.GetMinSafeTS(scope))
	}
	cache.updateMinSafeTS(scope, []uint64{3})
	cache.updateMinSafeTS(scope, nil)
	require.Equal(t, uint64(200), cache.GetMinSafeTS(scope))
}

type countedRPCClient struct {
	Client
	closes atomic.Int32
}

func (c *countedRPCClient) Close() error {
	c.closes.Add(1)
	return c.Client.Close()
}

type countedHTTPClient struct {
	pdhttp.Client
	closes atomic.Int32
}

func (c *countedHTTPClient) Close() { c.closes.Add(1) }

func (c *countedHTTPClient) GetMinResolvedTSByStoresIDs(context.Context, []uint64) (uint64, map[uint64]uint64, error) {
	return 1, nil, nil
}

func TestSharedClusterStoreOwnedHTTPClient(t *testing.T) {
	rpc, cluster, raw, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	mocktikv.BootstrapWithSingleStore(cluster)
	sc, err := NewSharedCluster(raw, nil, rpc, defaultOracleUpdateInterval)
	require.NoError(t, err)
	defer sc.Close()

	p := &mockKeyspacePD{
		Client:        raw,
		gcStateCalls:  new(atomic.Int32),
		txnSafePoints: map[uint32]*atomic.Uint64{42: {}},
		ksByName: map[string]*keyspacepb.KeyspaceMeta{
			"foo": {Name: "foo", Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 42}},
		},
	}
	codec, err := NewCodecPDClientWithKeyspace(ModeTxn, p, "foo")
	require.NoError(t, err)
	h := &countedHTTPClient{}
	store, err := sc.OpenKeyspaceStore("foo", codec, rpc, func(s *KVStore) { s.pdHttpClient = h })
	require.NoError(t, err)
	require.Same(t, h, store.GetPDHTTPClient())
	require.NoError(t, store.Close())
	require.Equal(t, int32(1), h.closes.Load())
}

func TestSharedClusterKeyspaceStores(t *testing.T) {
	rpc, cluster, raw, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	mocktikv.BootstrapWithSingleStore(cluster)
	p := &mockKeyspacePD{
		Client:        raw,
		closes:        new(atomic.Int32),
		gcStateCalls:  new(atomic.Int32),
		gcStateErr:    new(atomic.Pointer[error]),
		txnSafePoints: map[uint32]*atomic.Uint64{101: {}, 202: {}},
		ksByName: map[string]*keyspacepb.KeyspaceMeta{
			"a": {Name: "a", Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 101}, State: keyspacepb.KeyspaceState_ENABLED},
			"b": {Name: "b", Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: 202}, State: keyspacepb.KeyspaceState_ENABLED},
		},
	}
	p.txnSafePoints[101].Store(1000)
	p.txnSafePoints[202].Store(5000)
	r := &countedRPCClient{Client: rpc}
	h := &countedHTTPClient{}
	sc, err := NewSharedCluster(p, h, r, defaultOracleUpdateInterval, WithMaxCachedRegions(16))
	require.NoError(t, err)
	defer sc.Close()
	require.Same(t, h, sc.PDHTTPClient())
	open := func(name string) (*KVStore, error) {
		codec, err := NewCodecPDClientWithKeyspace(ModeTxn, sc.PDClient(), name)
		require.NoError(t, err)
		return sc.OpenKeyspaceStore(name, codec, sc.RPCClient())
	}
	a, err := open("a")
	require.NoError(t, err)
	b, err := open("b")
	require.NoError(t, err)
	for _, tc := range []struct {
		store *KVStore
		point uint64
	}{{a, 1000}, {b, 5000}} {
		for _, ts := range []uint64{900, 3000, 6000} {
			err := tc.store.CheckVisibility(ts)
			if ts < tc.point {
				var aborted *tikverr.ErrTxnAbortedByGC
				require.ErrorAs(t, err, &aborted)
				require.Equal(t, tc.point, aborted.TxnSafePoint)
			} else {
				require.NoError(t, err)
			}
		}
	}
	require.NoError(t, a.Close())
	require.Zero(t, p.closes.Load())
	require.Zero(t, r.closes.Load())
	require.Zero(t, h.closes.Load())
	require.False(t, sc.RegionCache().IsBackgroundRunnerClosed())
	require.NoError(t, sc.SafeTS().ctx.Err())
	require.Same(t, h, b.GetPDHTTPClient())
	require.Same(t, sc.Oracle(), b.GetOracle())
	_, err = b.CurrentTimestamp(oracle.GlobalTxnScope)
	require.NoError(t, err)
	_, err = b.GetRegionCache().LocateKey(retry.NewBackofferWithVars(t.Context(), 5000, nil), []byte("k"))
	require.NoError(t, err)
	require.NoError(t, b.Close())

	unavailable := status.Error(codes.Unimplemented, "unsupported")
	p.gcStateErr.Store(&unavailable)
	_, err = open("a")
	require.ErrorContains(t, err, "PD GetGCState API is unavailable and no etcd endpoints are configured")
	require.NoError(t, sc.Close())
	require.NoError(t, sc.Close())
	require.ErrorIs(t, sc.SafeTS().ctx.Err(), context.Canceled)
	require.True(t, sc.RegionCache().IsBackgroundRunnerClosed())
	require.Equal(t, int32(1), p.closes.Load())
	require.Equal(t, int32(1), r.closes.Load())
	require.Equal(t, int32(1), h.closes.Load())
	_, err = sc.OpenKeyspaceStore("closed", nil, nil)
	require.ErrorContains(t, err, "shared cluster is closed")
}

func TestSharedClusterConstructionFailure(t *testing.T) {
	rpc, _, raw, err := testutils.NewMockTiKV("", nil)
	require.NoError(t, err)
	p := &mockKeyspacePD{Client: raw, closes: new(atomic.Int32)}
	r := &countedRPCClient{Client: rpc}
	h := &countedHTTPClient{}
	sc, err := NewSharedCluster(p, h, r, 0)
	require.Error(t, err)
	require.Nil(t, sc)
	require.Equal(t, int32(1), p.closes.Load())
	require.Equal(t, int32(1), r.closes.Load())
	require.Equal(t, int32(1), h.closes.Load())
}

func TestResourceControlInfoAdapters(t *testing.T) {
	req := tikvrpc.NewRequest(tikvrpc.CmdScan, &kvrpcpb.ScanRequest{})
	req.Context.Peer = &metapb.Peer{StoreId: 42}
	info := NewResourceControlRequestInfo(req)
	require.Equal(t, uint64(42), info.StoreID())
	require.False(t, info.IsWrite())

	scan := &kvrpcpb.ScanResponse{Pairs: []*kvrpcpb.KvPair{{Value: []byte("value")}}}
	resp := NewResourceControlResponseInfo(&tikvrpc.Response{Resp: scan})
	require.Equal(t, uint64(scan.Size()), resp.ReadBytes())
}
