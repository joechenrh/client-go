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
	"errors"
	"fmt"
	"math"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/tikv/client-go/v2/internal/client"
	"github.com/tikv/client-go/v2/internal/locate"
	"github.com/tikv/client-go/v2/internal/logutil"
	"github.com/tikv/client-go/v2/metrics"
	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/client-go/v2/oracle/oracles"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/util"
	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/constants"
	pdhttp "github.com/tikv/pd/client/http"
	"go.uber.org/zap"
)

// SharedCluster owns the resources shared by keyspace stores.
// Close all stores before closing the cluster.
type SharedCluster struct {
	pdClient             pd.Client
	pdHTTPClient         pdhttp.Client
	rpcClient            Client
	regionCache          *RegionCache
	oracleUpdateInterval time.Duration
	newTSOClient         func(pd.APIContext) (pd.Client, error)
	tsoMu                sync.Mutex
	tsoOracles           map[uint32]*sharedTSOGroup
	safeTS               *SharedSafeTSCache
	closed               atomic.Bool
}

// NewSharedCluster takes ownership of the supplied clients, including on failure.
func NewSharedCluster(
	pdClient pd.Client,
	pdHTTPClient pdhttp.Client,
	rpcClient Client,
	oracleUpdateInterval time.Duration,
	regionCacheOpts ...locate.RegionCacheOpt,
) (*SharedCluster, error) {
	sc := &SharedCluster{pdClient: pdClient, pdHTTPClient: pdHTTPClient, rpcClient: rpcClient}
	sc.regionCache = newSharedRegionCache(pdClient, rpcClient, regionCacheOpts...)
	if oracleUpdateInterval <= 0 {
		_ = sc.Close()
		return nil, errors.New("updateInterval must be > 0")
	}
	sc.oracleUpdateInterval = oracleUpdateInterval
	sc.tsoOracles = make(map[uint32]*sharedTSOGroup)
	sc.newTSOClient = func(api pd.APIContext) (pd.Client, error) {
		return newPDClient(pdClient.GetServiceDiscovery().GetServiceURLs(), api)
	}
	sc.safeTS = newSharedSafeTSCache(pdClient, pdHTTPClient, rpcClient, sc.regionCache)
	return sc, nil
}

// RegionCache returns the shared physical region cache.
func (sc *SharedCluster) RegionCache() *RegionCache { return sc.regionCache }

// Oracle returns the default group's oracle, or nil until its first store opens.
func (sc *SharedCluster) Oracle() oracle.Oracle {
	sc.tsoMu.Lock()
	defer sc.tsoMu.Unlock()
	if g := sc.tsoOracles[constants.DefaultKeyspaceGroupID]; g != nil {
		return g.oracle
	}
	return nil
}

type sharedTSOGroup struct {
	id           uint32
	refs         int
	oracle       oracle.Oracle
	scopedClient pd.Client
}

func (g *sharedTSOGroup) close() {
	g.oracle.Close()
	if g.scopedClient != nil {
		g.scopedClient.Close()
	}
}

func (sc *SharedCluster) acquireTSOGroup(meta *keyspacepb.KeyspaceMeta) (*sharedTSOGroup, error) {
	id := constants.DefaultKeyspaceGroupID
	if raw := meta.GetConfig()[constants.TSOKeyspaceGroupIDKey]; raw != "" {
		n, err := strconv.ParseUint(raw, 10, 32)
		if err != nil {
			return nil, fmt.Errorf("keyspace %q has invalid %s %q: %w", meta.GetName(), constants.TSOKeyspaceGroupIDKey, raw, err)
		}
		id = uint32(n)
	}
	sc.tsoMu.Lock()
	defer sc.tsoMu.Unlock()
	if sc.closed.Load() {
		return nil, errors.New("shared cluster is closed")
	}
	if g := sc.tsoOracles[id]; g != nil {
		g.refs++
		return g, nil
	}
	g := &sharedTSOGroup{id: id, refs: 1}
	client := sc.pdClient
	if id != constants.DefaultKeyspaceGroupID {
		// PD routes TSO requests by the client keyspace, independently of the region codec.
		if meta.GetName() == "" {
			return nil, errors.New("non-default TSO group requires a keyspace name")
		}
		scoped, err := sc.newTSOClient(pd.NewAPIContextV2(meta.GetName()))
		if err != nil {
			return nil, err
		}
		g.scopedClient = scoped
		client = scoped
	}
	o, err := oracles.NewPdOracle(client, &oracles.PDOracleOptions{UpdateInterval: sc.oracleUpdateInterval})
	if err != nil {
		if g.scopedClient != nil {
			g.scopedClient.Close()
		}
		return nil, err
	}
	g.oracle = o
	sc.tsoOracles[id] = g
	return g, nil
}

func (sc *SharedCluster) releaseTSOGroup(g *sharedTSOGroup) {
	sc.tsoMu.Lock()
	defer sc.tsoMu.Unlock()
	g.refs--
	if g.refs == 0 && g.scopedClient != nil && !sc.closed.Load() {
		delete(sc.tsoOracles, g.id)
		g.close()
	}
}

// SafeTS returns the shared safe timestamp cache.
func (sc *SharedCluster) SafeTS() *SharedSafeTSCache { return sc.safeTS }

// PDClient returns the underlying PD client.
func (sc *SharedCluster) PDClient() pd.Client { return sc.pdClient }

// PDHTTPClient returns the optional PD HTTP client.
func (sc *SharedCluster) PDHTTPClient() pdhttp.Client { return sc.pdHTTPClient }

// RPCClient returns the underlying TiKV client.
func (sc *SharedCluster) RPCClient() Client { return sc.rpcClient }

// OpenKeyspaceStore borrows keyspace-specific views of the cluster's PD and
// RPC clients. The store closes neither client.
func (sc *SharedCluster) OpenKeyspaceStore(
	uuid string, pdClient *CodecPDClient, tikvClient Client, opts ...Option,
) (*KVStore, error) {
	if sc.closed.Load() {
		return nil, errors.New("shared cluster is closed")
	}
	opts = append(opts, func(s *KVStore) { s.shared = sc })
	return NewKVStore(uuid, pdClient, NewMockSafePointKV(), tikvClient, opts...)
}

// Close stops background work before releasing the cluster's clients.
func (sc *SharedCluster) Close() error {
	if sc.closed.Swap(true) {
		return nil
	}
	sc.safeTS.Close()
	sc.tsoMu.Lock()
	for _, g := range sc.tsoOracles {
		g.close()
	}
	clear(sc.tsoOracles)
	sc.tsoMu.Unlock()
	sc.regionCache.Close()
	if sc.pdHTTPClient != nil {
		sc.pdHTTPClient.Close()
	}
	var err error
	if sc.rpcClient != nil {
		err = sc.rpcClient.Close()
	}
	sc.pdClient.Close()
	return err
}

// WithMaxCachedRegions limits the shared region cache. Zero leaves it unlimited.
func WithMaxCachedRegions(limit int) locate.RegionCacheOpt {
	return locate.WithMaxCachedRegions(limit)
}

// newSharedRegionCache creates a cluster-wide RegionCache storing raw physical
// region keys and attaches its single ClientEventListener to rpcClient.
// Co-hosted keyspace KVStores attach zero-goroutine views via OpenKeyspaceStore.
func newSharedRegionCache(rawPDClient pd.Client, rpcClient Client, opts ...locate.RegionCacheOpt) *RegionCache {
	if rpcClient != nil {
		opts = append(opts, locate.WithRequestHealthFeedbackCallback(func(ctx context.Context, addr string) error {
			return requestHealthFeedbackFromKVClient(ctx, addr, rpcClient)
		}))
	}
	rc := locate.NewSharedRegionCache(rawPDClient, opts...)
	if rpcClient != nil {
		rpcClient.SetEventListener(rc.GetClientEventListener())
	}
	return rc
}

// SharedSafeTSCache maintains cluster-wide per-store and per-txnScope minimum
// safeTS values using a single background updater goroutine shared across all
// co-hosted keyspace KVStores targeting the same PD/TiKV cluster.
type SharedSafeTSCache struct {
	pdClient     pd.Client
	pdHttpClient pdhttp.Client
	tikvClient   Client
	regionCache  *locate.RegionCache

	safeTSMap sync.Map
	minSafeTS sync.Map

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// newSharedSafeTSCache starts a single cluster-wide safeTS updater goroutine.
func newSharedSafeTSCache(
	pdClient pd.Client,
	pdHTTPClient pdhttp.Client,
	tikvClient Client,
	regionCache *RegionCache,
) *SharedSafeTSCache {
	ctx, cancel := context.WithCancel(context.Background())
	sc := &SharedSafeTSCache{
		pdClient:     pdClient,
		pdHttpClient: pdHTTPClient,
		tikvClient:   tikvClient,
		regionCache:  regionCache,
		ctx:          ctx,
		cancel:       cancel,
	}
	sc.wg.Add(1)
	go sc.run()
	return sc
}

// Close stops the background safeTS updater goroutine and waits for it to exit.
func (sc *SharedSafeTSCache) Close() {
	if sc == nil {
		return
	}
	sc.cancel()
	sc.wg.Wait()
}

// GetMinSafeTS returns the minimum safeTS for the given txnScope.
func (sc *SharedSafeTSCache) GetMinSafeTS(txnScope string) uint64 {
	if sc == nil {
		return 0
	}
	if val, ok := sc.minSafeTS.Load(txnScope); ok {
		return val.(uint64)
	}
	return 0
}

func (sc *SharedSafeTSCache) getSafeTS(storeID uint64) (bool, uint64) {
	safeTS, ok := sc.safeTSMap.Load(storeID)
	if !ok {
		return false, 0
	}
	return true, safeTS.(uint64)
}

func (sc *SharedSafeTSCache) setSafeTS(storeID, safeTS uint64) {
	if safeTS == math.MaxUint64 {
		return
	}
	sc.safeTSMap.Store(storeID, safeTS)
}

func (sc *SharedSafeTSCache) setMinSafeTS(txnScope string, safeTS uint64) {
	if safeTS == math.MaxUint64 {
		return
	}
	sc.minSafeTS.Store(txnScope, safeTS)
}

func (sc *SharedSafeTSCache) updateMinSafeTS(txnScope string, storeIDs []uint64) {
	minSafeTS := uint64(math.MaxUint64)
	for _, store := range storeIDs {
		_, ts := sc.getSafeTS(store)
		minSafeTS = min(minSafeTS, ts)
	}
	if isValidSafeTS(minSafeTS) && minSafeTS >= sc.GetMinSafeTS(txnScope) {
		sc.setMinSafeTS(txnScope, minSafeTS)
	}
}

func (sc *SharedSafeTSCache) run() {
	defer sc.wg.Done()
	ctx := util.WithInternalSourceType(sc.ctx, util.InternalTxnGC)
	sc.updateOnce(ctx)
	t := time.NewTicker(safeTSUpdateInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			sc.updateOnce(ctx)
		}
	}
}

func (sc *SharedSafeTSCache) updateGlobalTxnScopeTSFromPD(ctx context.Context) bool {
	if sc.pdClient == nil {
		return false
	}
	stores := sc.regionCache.GetAllStores()
	for _, store := range stores {
		if _, ok := store.GetLabelValue(DCLabelKey); ok {
			return false
		}
	}
	if sc.pdHttpClient == nil {
		return false
	}
	clusterMinSafeTS, _, err := sc.pdHttpClient.GetMinResolvedTSByStoresIDs(ctx, nil)
	if err != nil {
		logutil.BgLogger().Debug("shared safeTS: get cluster min resolved TS from PD failed", zap.Error(err))
		return false
	}
	if isValidSafeTS(clusterMinSafeTS) {
		preSafeTS := sc.GetMinSafeTS(oracle.GlobalTxnScope)
		if preSafeTS <= clusterMinSafeTS {
			sc.setMinSafeTS(oracle.GlobalTxnScope, clusterMinSafeTS)
			metrics.TiKVSafeTSUpdateCounter.WithLabelValues("success", "cluster").Inc()
			metrics.TiKVMinSafeTSGapSeconds.WithLabelValues("cluster").Set(time.Since(oracle.GetTimeFromTS(clusterMinSafeTS)).Seconds())
		}
		return true
	}
	return false
}

func (sc *SharedSafeTSCache) updateOnce(ctx context.Context) {
	if sc.regionCache == nil || sc.tikvClient == nil {
		return
	}
	if sc.updateGlobalTxnScopeTSFromPD(ctx) {
		return
	}
	stores := sc.regionCache.GetAllStores()
	if len(stores) == 0 {
		return
	}
	var (
		err                 error
		storeMinResolvedTSs map[uint64]uint64
	)
	if sc.pdHttpClient != nil {
		storeIDs := make([]uint64, len(stores))
		for i, store := range stores {
			storeIDs[i] = store.StoreID()
		}
		_, storeMinResolvedTSs, err = sc.pdHttpClient.GetMinResolvedTSByStoresIDs(ctx, storeIDs)
	}
	var wg sync.WaitGroup
	wg.Add(len(stores))
	for _, store := range stores {
		storeID := store.StoreID()
		storeAddr := store.GetAddr()
		if store.IsTiFlash() {
			storeAddr = store.GetPeerAddr()
		}
		go func(storeID uint64, storeAddr string) {
			defer wg.Done()
			var safeTS uint64
			storeIDStr := strconv.FormatUint(storeID, 10)
			if storeMinResolvedTSs == nil || !isValidSafeTS(storeMinResolvedTSs[storeID]) || err != nil {
				resp, rerr := sc.tikvClient.SendRequest(
					ctx, storeAddr, tikvrpc.NewRequest(
						tikvrpc.CmdStoreSafeTS, &kvrpcpb.StoreSafeTSRequest{
							KeyRange: &kvrpcpb.KeyRange{StartKey: []byte(""), EndKey: []byte("")},
						}, kvrpcpb.Context{RequestSource: util.RequestSourceFromCtx(ctx)},
					), client.ReadTimeoutShort,
				)
				if rerr != nil || resp == nil || resp.Resp == nil {
					metrics.TiKVSafeTSUpdateCounter.WithLabelValues("fail", storeIDStr).Inc()
					return
				}
				safeTSResp, ok := resp.Resp.(*kvrpcpb.StoreSafeTSResponse)
				if !ok {
					metrics.TiKVSafeTSUpdateCounter.WithLabelValues("fail", storeIDStr).Inc()
					return
				}
				safeTS = safeTSResp.GetSafeTs()
			} else {
				safeTS = storeMinResolvedTSs[storeID]
			}
			_, preSafeTS := sc.getSafeTS(storeID)
			if preSafeTS > safeTS {
				return
			}
			sc.setSafeTS(storeID, safeTS)
			metrics.TiKVSafeTSUpdateCounter.WithLabelValues("success", storeIDStr).Inc()
		}(storeID, storeAddr)
	}
	wg.Wait()
	txnScopeMap := make(map[string][]uint64)
	for _, store := range stores {
		txnScopeMap[oracle.GlobalTxnScope] = append(txnScopeMap[oracle.GlobalTxnScope], store.StoreID())
		if label, ok := store.GetLabelValue(DCLabelKey); ok {
			txnScopeMap[label] = append(txnScopeMap[label], store.StoreID())
		}
	}
	for txnScope, storeIDs := range txnScopeMap {
		sc.updateMinSafeTS(txnScope, storeIDs)
	}
}
