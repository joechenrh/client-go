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

package locate

import (
	"bytes"
	"sync/atomic"

	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/pkg/errors"
	"github.com/tikv/client-go/v2/config/retry"
	"github.com/tikv/client-go/v2/internal/apicodec"
	"github.com/tikv/client-go/v2/internal/logutil"
	"github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/util/redact"
	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/clients/router"
	"go.uber.org/zap"
)

// NewSharedRegionCache creates a cluster-wide RegionCache storing raw physical
// (keyspace-encoded) region boundaries, backed by a single storeCache and a
// single background runner. Co-hosted keyspaces create zero-goroutine views via
// NewKeyspaceView, sharing cached regions, store topology, liveness checks,
// health feedback, and region GC without per-keyspace background goroutines.
func NewSharedRegionCache(rawPDClient pd.Client, opt ...RegionCacheOpt) *RegionCache {
	return NewRegionCache(rawPDClient, opt...)
}

// NewKeyspaceView creates a zero-goroutine RegionCache view backed by c.
// Closing the returned view is a no-op; the owner must close c on process shutdown.
func (c *RegionCache) NewKeyspaceView(pdClient pd.Client) *RegionCache {
	root := c
	if c.shared != nil {
		root = c.shared
	}
	codec := apicodec.NewCodecV1(apicodec.ModeRaw)
	if codecPDClient, ok := pdClient.(*CodecPDClient); ok {
		codec = codecPDClient.GetCodec()
	}
	var start, end []byte
	if codec.GetAPIVersion() == kvrpcpb.APIVersion_V2 {
		start, end = codec.EncodeRegionRange(nil, nil)
	}
	return &RegionCache{
		viewStart:                     start,
		viewEnd:                       end,
		shared:                        root,
		pdClient:                      pdClient.WithCallerComponent("region-cache"),
		codec:                         codec,
		enableForwarding:              root.enableForwarding,
		requestHealthFeedbackCallback: root.requestHealthFeedbackCallback,
		stores:                        root.stores,
		bg:                            root.bg,
		clusterID:                     root.clusterID,
	}
}

func (c *RegionCache) regionBelongsToView(r *Region) bool {
	// A physical region can span multiple keyspaces. An empty end is unbounded.
	return len(c.viewEnd) == 0 || (bytes.Compare(r.StartKey(), c.viewEnd) < 0 &&
		(len(r.EndKey()) == 0 || bytes.Compare(r.EndKey(), c.viewStart) > 0))
}

func (c *RegionCache) isV2View() bool {
	return c.codec != nil && c.codec.GetAPIVersion() == kvrpcpb.APIVersion_V2
}

func (c *RegionCache) encodeKeyForShared(key []byte, isEndKey bool) []byte {
	if c.codec == nil {
		return key
	}
	if isEndKey && len(key) == 0 {
		if c.isV2View() {
			_, encEnd := c.codec.EncodeRegionRange(nil, nil)
			return encEnd
		}
		return nil
	}
	return c.codec.EncodeRegionKey(key)
}

func (c *RegionCache) encodeRangeForShared(startKey, endKey []byte) ([]byte, []byte) {
	if c.codec == nil {
		return startKey, endKey
	}
	return c.codec.EncodeRegionRange(startKey, endKey)
}

func (c *RegionCache) decodeLocationForShared(loc *KeyLocation) (*KeyLocation, error) {
	if loc == nil || c.codec == nil {
		return loc, nil
	}
	decodedStart, decodedEnd, err := c.codec.DecodeRegionRange(loc.StartKey, loc.EndKey)
	if err != nil {
		return nil, err
	}
	var decodedBuckets *metapb.Buckets
	if loc.Buckets != nil {
		bCopy := *loc.Buckets
		decodedKeys, berr := c.codec.DecodeBucketKeys(loc.Buckets.Keys)
		if berr != nil {
			return nil, berr
		}
		bCopy.Keys = decodedKeys
		decodedBuckets = &bCopy
	}
	return &KeyLocation{
		Region:   loc.Region,
		StartKey: decodedStart,
		EndKey:   decodedEnd,
		Buckets:  decodedBuckets,
	}, nil
}

func (c *RegionCache) decodeMetaForShared(meta *metapb.Region) (*metapb.Region, bool) {
	if meta == nil || c.codec == nil {
		return meta, true
	}
	decodedStart, decodedEnd, err := c.codec.DecodeRegionRange(meta.StartKey, meta.EndKey)
	if err != nil {
		return nil, false
	}
	cp := *meta
	cp.StartKey = decodedStart
	cp.EndKey = decodedEnd
	return &cp, true
}

func (c *RegionCache) decodeRegionForShared(r *Region) (*Region, error) {
	if r == nil {
		return nil, nil
	}
	metaCopy := *r.meta
	if c.codec != nil {
		start, end, err := c.codec.DecodeRegionRange(r.StartKey(), r.EndKey())
		if err != nil {
			return nil, err
		}
		metaCopy.StartKey, metaCopy.EndKey = start, end
	}
	// A pass-through codec may return the B-tree's own key slices.
	metaCopy.StartKey = bytes.Clone(metaCopy.StartKey)
	metaCopy.EndKey = bytes.Clone(metaCopy.EndKey)
	rs := r.getStore()
	if c.codec != nil && rs != nil && rs.buckets != nil {
		bCopy := *rs.buckets
		decodedKeys, berr := c.codec.DecodeBucketKeys(rs.buckets.Keys)
		if berr != nil {
			return nil, berr
		}
		bCopy.Keys = decodedKeys
		rsCopy := rs.clone()
		rsCopy.buckets = &bCopy
		rs = rsCopy
	}
	decoded := &Region{
		meta:          &metaCopy,
		ttl:           atomic.LoadInt64(&r.ttl),
		syncFlags:     atomic.LoadInt32(&r.syncFlags),
		invalidReason: InvalidReason(atomic.LoadInt32((*int32)(&r.invalidReason))),
	}
	decoded.setStore(rs)
	return decoded, nil
}

func (c *RegionCache) locateKeyShared(bo *retry.Backoffer, key []byte) (*KeyLocation, error) {
	loc, err := c.shared.LocateKey(bo, c.encodeKeyForShared(key, false))
	if err != nil {
		return nil, err
	}
	return c.decodeLocationForShared(loc)
}

func (c *RegionCache) tryLocateKeyShared(key []byte) *KeyLocation {
	loc := c.shared.TryLocateKey(c.encodeKeyForShared(key, false))
	if loc == nil {
		return nil
	}
	decoded, err := c.decodeLocationForShared(loc)
	if err != nil {
		return nil
	}
	return decoded
}

func (c *RegionCache) locateEndKeyShared(bo *retry.Backoffer, key []byte) (*KeyLocation, error) {
	loc, err := c.shared.LocateEndKey(bo, c.encodeKeyForShared(key, true))
	if err != nil {
		return nil, err
	}
	return c.decodeLocationForShared(loc)
}

func (c *RegionCache) locateKeyRangeShared(bo *retry.Backoffer, startKey, endKey []byte) ([]*KeyLocation, error) {
	encStart, encEnd := c.encodeRangeForShared(startKey, endKey)
	locs, err := c.shared.LocateKeyRange(bo, encStart, encEnd)
	if err != nil {
		return nil, err
	}
	out := make([]*KeyLocation, 0, len(locs))
	for _, loc := range locs {
		decoded, err := c.decodeLocationForShared(loc)
		if err != nil {
			return nil, err
		}
		out = append(out, decoded)
	}
	return out, nil
}

func (c *RegionCache) batchLocateKeyRangesShared(bo *retry.Backoffer, keyRanges []kv.KeyRange, opts ...BatchLocateKeyRangesOpt) ([]*KeyLocation, error) {
	encRanges := make([]kv.KeyRange, len(keyRanges))
	for i, kr := range keyRanges {
		encRanges[i].StartKey, encRanges[i].EndKey = c.encodeRangeForShared(kr.StartKey, kr.EndKey)
	}
	locs, err := c.shared.BatchLocateKeyRanges(bo, encRanges, opts...)
	if err != nil {
		return nil, err
	}
	out := make([]*KeyLocation, 0, len(locs))
	for _, loc := range locs {
		decoded, err := c.decodeLocationForShared(loc)
		if err != nil {
			return nil, err
		}
		out = append(out, decoded)
	}
	return out, nil
}

func (c *RegionCache) locateRegionByIDShared(bo *retry.Backoffer, regionID uint64) (*KeyLocation, error) {
	loc, err := c.shared.LocateRegionByID(bo, regionID)
	if err != nil {
		return nil, err
	}
	return c.decodeLocationForShared(loc)
}

func (c *RegionCache) locateRegionByIDFromPDShared(bo *retry.Backoffer, regionID uint64) (*KeyLocation, error) {
	loc, err := c.shared.LocateRegionByIDFromPD(bo, regionID)
	if err != nil {
		return nil, err
	}
	return c.decodeLocationForShared(loc)
}

func (c *RegionCache) batchLoadRegionsWithKeyRangeShared(bo *retry.Backoffer, startKey, endKey []byte, count int) ([]*Region, error) {
	encStart, encEnd := c.encodeRangeForShared(startKey, endKey)
	regions, err := c.shared.BatchLoadRegionsWithKeyRange(bo, encStart, encEnd, count)
	if err != nil {
		return nil, err
	}
	out := make([]*Region, 0, len(regions))
	for _, r := range regions {
		decoded, err := c.decodeRegionForShared(r)
		if err != nil {
			return nil, err
		}
		out = append(out, decoded)
	}
	return out, nil
}

func (c *RegionCache) batchLoadRegionsWithKeyRangesShared(bo *retry.Backoffer, keyRanges []router.KeyRange, count int, opts ...BatchLocateKeyRangesOpt) ([]*Region, error) {
	encRanges := make([]router.KeyRange, len(keyRanges))
	for i, kr := range keyRanges {
		encRanges[i].StartKey, encRanges[i].EndKey = c.encodeRangeForShared(kr.StartKey, kr.EndKey)
	}
	regions, err := c.shared.BatchLoadRegionsWithKeyRanges(bo, encRanges, count, opts...)
	if err != nil {
		return nil, err
	}
	out := make([]*Region, 0, len(regions))
	for _, r := range regions {
		decoded, err := c.decodeRegionForShared(r)
		if err != nil {
			return nil, err
		}
		out = append(out, decoded)
	}
	return out, nil
}

func (c *RegionCache) getTiKVRPCContextShared(bo *retry.Backoffer, id RegionVerID, replicaRead kv.ReplicaReadType, followerStoreSeed uint32, opts ...StoreSelectorOption) (*RPCContext, error) {
	r := c.getPhysicalRegionWithRLock(id)
	if r == nil || !c.regionBelongsToView(r) {
		return nil, nil
	}
	ctx, err := c.shared.tiKVRPCContextForRegion(bo, r, replicaRead, followerStoreSeed, opts...)
	if err != nil || ctx == nil {
		return ctx, err
	}
	decodedMeta, ok := c.decodeMetaForShared(ctx.Meta)
	if !ok {
		return nil, nil
	}
	ctx.Meta = decodedMeta
	return ctx, nil
}

func (c *RegionCache) getTiFlashRPCContextShared(bo *retry.Backoffer, id RegionVerID, loadBalance bool, labelFilter LabelFilter) (*RPCContext, TiFlashRPCContextUnavailableDetail, error) {
	if r := c.getPhysicalRegionWithRLock(id); r == nil || !c.regionBelongsToView(r) {
		return nil, TiFlashRPCContextUnavailableDetail{Reason: TiFlashRPCContextUnavailableCachedRegionMissing}, nil
	}
	ctx, detail, err := c.shared.GetTiFlashRPCContext(bo, id, loadBalance, labelFilter)
	if err != nil || ctx == nil {
		return ctx, detail, err
	}
	decodedMeta, ok := c.decodeMetaForShared(ctx.Meta)
	if !ok {
		return nil, TiFlashRPCContextUnavailableDetail{Reason: TiFlashRPCContextUnavailableCachedRegionMissing}, nil
	}
	ctx.Meta = decodedMeta
	return ctx, detail, nil
}

// onRegionEpochNotMatchShared handles EpochNotMatch for a keyspace view over a
// shared physical-key RegionCache.
//
// In API v2, DecodeResponse clamps StartKey/EndKey of regions spanning keyspace
// boundaries to empty slices, which is lossy and cannot be safely re-encoded
// back into the shared physical B-Tree. For any region touching a keyspace
// boundary (empty StartKey or EndKey), we invalidate ctx.Region in the shared
// cache so the next lookup reloads the exact un-clamped physical region from PD.
// Regions strictly interior to the keyspace have non-empty StartKey and EndKey
// and can be losslessly re-encoded and inserted into the shared cache directly.
func (c *RegionCache) onRegionEpochNotMatchShared(bo *retry.Backoffer, ctx *RPCContext, currentRegions []*metapb.Region) (bool, error) {
	if r := c.getPhysicalRegionWithRLock(ctx.Region); r != nil && !c.regionBelongsToView(r) {
		return false, nil
	}
	if c.codec == nil {
		return c.shared.OnRegionEpochNotMatch(bo, ctx, currentRegions)
	}
	if len(currentRegions) == 0 {
		c.InvalidateCachedRegionWithReason(ctx.Region, EpochNotMatch)
		return false, nil
	}
	for _, meta := range currentRegions {
		if meta.GetId() == ctx.Region.id &&
			(meta.GetRegionEpoch().GetConfVer() < ctx.Region.confVer ||
				meta.GetRegionEpoch().GetVersion() < ctx.Region.ver) {
			err := errors.Errorf("region epoch is ahead of tikv. rpc ctx: %+v, currentRegions: %+v", ctx, redact.RegionMetas(currentRegions))
			logutil.Logger(bo.GetCtx()).Info("region epoch is ahead of tikv", zap.Error(err))
			return true, bo.Backoff(retry.BoRegionMiss, err)
		}
	}
	encoded := make([]*metapb.Region, 0, len(currentRegions))
	for _, meta := range currentRegions {
		if c.isV2View() && (len(meta.StartKey) == 0 || len(meta.EndKey) == 0) {
			c.InvalidateCachedRegionWithReason(ctx.Region, EpochNotMatch)
			return false, nil
		}
		encStart, encEnd := c.encodeRangeForShared(meta.StartKey, meta.EndKey)
		cp := *meta
		cp.StartKey = encStart
		cp.EndKey = encEnd
		encoded = append(encoded, &cp)
	}
	return c.shared.OnRegionEpochNotMatch(bo, ctx, encoded)
}
