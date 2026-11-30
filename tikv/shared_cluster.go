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
	"math"
	"strconv"
	"sync"
	"time"

	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/tikv/client-go/v2/internal/client"
	"github.com/tikv/client-go/v2/internal/locate"
	"github.com/tikv/client-go/v2/internal/logutil"
	"github.com/tikv/client-go/v2/metrics"
	"github.com/tikv/client-go/v2/oracle"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/util"
	pd "github.com/tikv/pd/client"
	pdhttp "github.com/tikv/pd/client/http"
	"go.uber.org/zap"
)

// NewSharedRegionCache creates a cluster-wide RegionCache storing raw physical
// region keys and attaches its single ClientEventListener to rpcClient.
// Co-hosted keyspace KVStores attach zero-goroutine views via WithSharedRegionCache.
func NewSharedRegionCache(rawPDClient pd.Client, rpcClient Client) *RegionCache {
	var opts []locate.RegionCacheOpt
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

// NewSharedSafeTSCache starts a single cluster-wide safeTS updater goroutine.
func NewSharedSafeTSCache(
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

// WithSharedRegionCache attaches a zero-goroutine keyspace view backed by a
// shared cluster-wide physical RegionCache (created via NewSharedRegionCache).
func WithSharedRegionCache(shared *RegionCache) Option {
	return func(o *KVStore) {
		o.preInit.sharedRegionCache = shared
	}
}

// WithSharedOracle reuses a shared cluster-wide Oracle instead of starting a
// per-KVStore oracle updater goroutine. Closing the KVStore will not close o.
func WithSharedOracle(shared oracle.Oracle) Option {
	return func(o *KVStore) {
		o.preInit.sharedOracle = shared
	}
}

// WithSharedSafeTS reuses a shared cluster-wide SharedSafeTSCache instead of
// starting a per-KVStore safeTSUpdater goroutine.
func WithSharedSafeTS(shared *SharedSafeTSCache) Option {
	return func(o *KVStore) {
		o.preInit.sharedSafeTS = shared
	}
}

// WithSharedPDHTTPClient reuses a shared cluster-wide PD HTTP client instead of
// creating a per-KVStore HTTP client. Closing the KVStore will not close it.
func WithSharedPDHTTPClient(shared pdhttp.Client) Option {
	return func(o *KVStore) {
		o.preInit.sharedPDHTTPClient = shared
	}
}

// WithLazyTxnSafePoint disables the per-KVStore background txnSafePoint poller
// goroutine and refreshes txnSafePoint lazily on CheckVisibility when stale.
func WithLazyTxnSafePoint() Option {
	return func(o *KVStore) {
		o.preInit.lazyTxnSafePoint = true
	}
}
