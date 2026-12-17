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
	"math"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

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
	pdhttp "github.com/tikv/pd/client/http"
	"go.uber.org/zap"
)

// SharedCluster owns the resources shared by keyspace stores.
// Close all stores before closing the cluster.
type SharedCluster struct {
	pdClient     pd.Client
	pdHTTPClient pdhttp.Client
	rpcClient    Client
	regionCache  *RegionCache
	oracle       oracle.Oracle
	safeTS       *SharedSafeTSCache
	closed       atomic.Bool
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
	o, err := oracles.NewPdOracle(pdClient, &oracles.PDOracleOptions{UpdateInterval: oracleUpdateInterval})
	if err != nil {
		_ = sc.Close()
		return nil, err
	}
	sc.oracle = o
	sc.safeTS = newSharedSafeTSCache(pdClient, pdHTTPClient, rpcClient, sc.regionCache)
	return sc, nil
}

// RegionCache returns the shared physical region cache.
func (sc *SharedCluster) RegionCache() *RegionCache { return sc.regionCache }

// Oracle returns the shared timestamp oracle.
func (sc *SharedCluster) Oracle() oracle.Oracle { return sc.oracle }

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
	opts = append(opts,
		withSharedRegionCache(sc.regionCache),
		withSharedOracle(sc.oracle),
		withSharedSafeTS(sc.safeTS),
		withSharedPDHTTPClient(sc.pdHTTPClient),
		withLazyTxnSafePoint(),
		withBorrowedClients(),
	)
	return NewKVStore(uuid, pdClient, NewMockSafePointKV(), tikvClient, opts...)
}

func withBorrowedClients() Option {
	return func(s *KVStore) { s.borrowedClients = true }
}

// Close stops background work before releasing the cluster's clients.
func (sc *SharedCluster) Close() error {
	if sc.closed.Swap(true) {
		return nil
	}
	sc.safeTS.Close()
	if sc.oracle != nil {
		sc.oracle.Close()
	}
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
// Co-hosted keyspace KVStores attach zero-goroutine views via withSharedRegionCache.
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
	if len(storeIDs) < 1 {
		sc.setMinSafeTS(txnScope, 0)
		return
	}
	for _, store := range storeIDs {
		ok, safeTS := sc.getSafeTS(store)
		if ok {
			if safeTS != 0 && safeTS < minSafeTS {
				minSafeTS = safeTS
			}
		} else {
			minSafeTS = 0
		}
	}
	if minSafeTS == math.MaxUint64 {
		minSafeTS = 0
	}
	sc.setMinSafeTS(txnScope, minSafeTS)
}

func (sc *SharedSafeTSCache) run() {
	defer sc.wg.Done()
	t := time.NewTicker(safeTSUpdateInterval)
	defer t.Stop()
	ctx := util.WithInternalSourceType(sc.ctx, util.InternalTxnGC)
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

type kvStorePreInitOptions struct {
	sharedRegionCache       *locate.RegionCache
	sharedOracle            oracle.Oracle
	sharedSafeTS            *SharedSafeTSCache
	sharedPDHTTPClient      pdhttp.Client
	lazyTxnSafePoint        bool
	hasOracleUpdateInterval bool
	oracleUpdateInterval    time.Duration
}

// withSharedRegionCache attaches a zero-goroutine keyspace view backed by a
// shared cluster-wide physical RegionCache (created via newSharedRegionCache).
func withSharedRegionCache(shared *RegionCache) Option {
	return func(o *KVStore) {
		o.preInit.sharedRegionCache = shared
	}
}

// withSharedOracle reuses a shared cluster-wide Oracle instead of starting a
// per-KVStore oracle updater goroutine. Closing the KVStore will not close o.
func withSharedOracle(shared oracle.Oracle) Option {
	return func(o *KVStore) {
		o.preInit.sharedOracle = shared
	}
}

// withSharedSafeTS reuses a shared cluster-wide SharedSafeTSCache instead of
// starting a per-KVStore safeTSUpdater goroutine.
func withSharedSafeTS(shared *SharedSafeTSCache) Option {
	return func(o *KVStore) {
		o.preInit.sharedSafeTS = shared
	}
}

// withSharedPDHTTPClient reuses a shared cluster-wide PD HTTP client instead of
// creating a per-KVStore HTTP client. Closing the KVStore will not close it.
func withSharedPDHTTPClient(shared pdhttp.Client) Option {
	return func(o *KVStore) {
		o.preInit.sharedPDHTTPClient = shared
	}
}

// withLazyTxnSafePoint disables the per-KVStore background txnSafePoint poller
// goroutine and refreshes txnSafePoint lazily on CheckVisibility when stale.
func withLazyTxnSafePoint() Option {
	return func(o *KVStore) {
		o.preInit.lazyTxnSafePoint = true
	}
}
