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
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/keyspacepb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/config/retry"
	"github.com/tikv/client-go/v2/internal/apicodec"
	"github.com/tikv/client-go/v2/internal/mockstore/mocktikv"
	"github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/tikvrpc"
	pd "github.com/tikv/pd/client"
	"github.com/tikv/pd/client/clients/router"
	"github.com/tikv/pd/client/opt"
	"github.com/tikv/pd/client/pkg/caller"
)

func newAPIv2CodecPDClient(t *testing.T, rawPD pd.Client, id uint32, name string) (*CodecPDClient, apicodec.Codec) {
	t.Helper()
	codec, err := apicodec.NewCodecV2(apicodec.ModeTxn, &keyspacepb.KeyspaceMeta{
		Keyspace: &keyspacepb.KeyspaceMeta_Id{Id: id},
		Name:     name,
	})
	require.NoError(t, err)
	return &CodecPDClient{Client: rawPD.WithCallerComponent("test-codec-pd"), codec: codec}, codec
}

type nonClosingTestPD struct {
	pd.Client
}

func (nonClosingTestPD) Close() {}

func (p nonClosingTestPD) WithCallerComponent(c caller.Component) pd.Client {
	return nonClosingTestPD{Client: p.Client.WithCallerComponent(c)}
}

type countingTestPD struct {
	pd.Client
	getRegionCalls *atomic.Int32
}

func (c *countingTestPD) GetRegion(ctx context.Context, key []byte, opts ...opt.GetRegionOption) (*router.Region, error) {
	c.getRegionCalls.Add(1)
	return c.Client.GetRegion(ctx, key, opts...)
}

func (c *countingTestPD) WithCallerComponent(comp caller.Component) pd.Client {
	return &countingTestPD{
		Client:         c.Client.WithCallerComponent(comp),
		getRegionCalls: c.getRegionCalls,
	}
}

func TestSharedRegionCacheAPIv2CrossKeyspaceSharing(t *testing.T) {
	mvccStore := mocktikv.MustNewMVCCStore()
	defer func() { _ = mvccStore.Close() }()
	cluster := mocktikv.NewCluster(mvccStore)
	storeIDs, peerIDs, regionID, _ := mocktikv.BootstrapWithMultiStores(cluster, 2)
	rawBasePD := mocktikv.NewPDClient(cluster)
	defer rawBasePD.Close()

	var getRegionCalls atomic.Int32
	countingPD := &countingTestPD{
		Client:         rawBasePD,
		getRegionCalls: &getRegionCalls,
	}

	shared := NewSharedRegionCache(countingPD)
	defer shared.Close()

	ks1PD, codec1 := newAPIv2CodecPDClient(t, nonClosingTestPD{countingPD}, 101, "ks_101")
	ks2PD, codec2 := newAPIv2CodecPDClient(t, nonClosingTestPD{countingPD}, 202, "ks_202")

	view1 := shared.NewKeyspaceView(ks1PD)
	view2 := shared.NewKeyspaceView(ks2PD)

	bo := retry.NewBackofferWithVars(context.Background(), 5000, nil)

	// 1. Initial single region ["", "") covers both keyspaces.
	// view1 loads from PD once; view2 hits the shared physical cache with 0 extra PD RPCs.
	loc1, err := view1.LocateKey(bo, []byte("alpha"))
	require.NoError(t, err)
	require.Equal(t, regionID, loc1.Region.GetID())
	require.Empty(t, loc1.StartKey)
	require.Empty(t, loc1.EndKey)
	require.Equal(t, int32(1), getRegionCalls.Load())

	loc2, err := view2.LocateKey(bo, []byte("alpha"))
	require.NoError(t, err)
	require.Equal(t, regionID, loc2.Region.GetID())
	require.Empty(t, loc2.StartKey)
	require.Empty(t, loc2.EndKey)
	require.Equal(t, int32(1), getRegionCalls.Load(), "ks2 should hit shared cache populated by ks1")

	// TryLocateKey and LocateEndKey("") also hit shared cache.
	try1 := view1.TryLocateKey([]byte("beta"))
	require.NotNil(t, try1)
	require.Equal(t, regionID, try1.Region.GetID())
	end1, err := view1.LocateEndKey(bo, []byte(""))
	require.NoError(t, err)
	require.Equal(t, regionID, end1.Region.GetID())
	end2, err := view2.LocateEndKey(bo, nil)
	require.NoError(t, err)
	require.Equal(t, regionID, end2.Region.GetID())
	require.Equal(t, int32(1), getRegionCalls.Load())

	// RPCContext exposes decoded Meta boundaries for each view.
	rpcCtx1, err := view1.GetTiKVRPCContext(bo, loc1.Region, kv.ReplicaReadLeader, 0)
	require.NoError(t, err)
	require.NotNil(t, rpcCtx1)
	require.Empty(t, rpcCtx1.Meta.StartKey)
	require.Empty(t, rpcCtx1.Meta.EndKey)
	require.Equal(t, storeIDs[0], rpcCtx1.Store.StoreID())

	// Leader update from view1 is immediately visible to view2.
	newLeaderPeer := &metapb.Peer{Id: peerIDs[1], StoreId: storeIDs[1]}
	view1.UpdateLeader(loc1.Region, newLeaderPeer, 0)
	rpcCtx2, err := view2.GetTiKVRPCContext(bo, loc2.Region, kv.ReplicaReadLeader, 0)
	require.NoError(t, err)
	require.NotNil(t, rpcCtx2)
	require.Equal(t, storeIDs[1], rpcCtx2.Store.StoreID())

	// 2. Physically split inside ks1 at "m", at ks2 boundary, and inside ks2 at "k".
	ks1MidPhys := codec1.EncodeRegionKey([]byte("m"))
	ks2StartPhys, _ := codec2.EncodeRegionRange(nil, nil)
	ks2MidPhys := codec2.EncodeRegionKey([]byte("k"))

	r1MidID, r1MidPeers := cluster.AllocID(), cluster.AllocIDs(2)
	cluster.SplitRaw(regionID, r1MidID, ks1MidPhys, r1MidPeers, r1MidPeers[0])
	r2StartID, r2StartPeers := cluster.AllocID(), cluster.AllocIDs(2)
	cluster.SplitRaw(r1MidID, r2StartID, ks2StartPhys, r2StartPeers, r2StartPeers[0])
	r2MidID, r2MidPeers := cluster.AllocID(), cluster.AllocIDs(2)
	cluster.SplitRaw(r2StartID, r2MidID, ks2MidPhys, r2MidPeers, r2MidPeers[0])

	// Boundary OnRegionEpochNotMatch (clamped StartKey or EndKey empty) must invalidate
	// the old entry in shared cache so subsequent lookups reload exact physical boundaries.
	retryReq, err := view1.OnRegionEpochNotMatch(bo, rpcCtx1, []*metapb.Region{
		{
			Id:          regionID,
			StartKey:    nil, // clamped boundary
			EndKey:      []byte("m"),
			RegionEpoch: &metapb.RegionEpoch{ConfVer: 1, Version: 2},
		},
	})
	require.NoError(t, err)
	require.False(t, retryReq)

	// LocateKeyRange on ks1 sees exact decoded ranges ["", "m") and ["m", "").
	ks1Locs, err := view1.LocateKeyRange(bo, nil, nil)
	require.NoError(t, err)
	require.Len(t, ks1Locs, 2)
	require.Empty(t, ks1Locs[0].StartKey)
	require.Equal(t, []byte("m"), ks1Locs[0].EndKey)
	require.Equal(t, []byte("m"), ks1Locs[1].StartKey)
	require.Empty(t, ks1Locs[1].EndKey)

	// LocateKeyRange on ks2 sees exact decoded ranges ["", "k") and ["k", "").
	ks2Locs, err := view2.LocateKeyRange(bo, nil, nil)
	require.NoError(t, err)
	require.Len(t, ks2Locs, 2)
	require.Empty(t, ks2Locs[0].StartKey)
	require.Equal(t, []byte("k"), ks2Locs[0].EndKey)
	require.Equal(t, []byte("k"), ks2Locs[1].StartKey)
	require.Empty(t, ks2Locs[1].EndKey)

	// LocateEndKey("m") on ks1 selects the region ending at "m" (inclusive end).
	endMid, err := view1.LocateEndKey(bo, []byte("m"))
	require.NoError(t, err)
	require.Equal(t, ks1Locs[0].Region, endMid.Region)
	require.Equal(t, []byte("m"), endMid.EndKey)

	// LocateEndKey("") on ks1 selects the last region of ks1 (not ks2!).
	endLast, err := view1.LocateEndKey(bo, []byte(""))
	require.NoError(t, err)
	require.Equal(t, ks1Locs[1].Region, endLast.Region)
	require.Equal(t, []byte("m"), endLast.StartKey)
	require.Empty(t, endLast.EndKey)

	// BatchLocateKeyRanges & LoadRegionsInKeyRange return properly decoded regions.
	batchLocs, err := view2.BatchLocateKeyRanges(bo, []kv.KeyRange{
		{StartKey: []byte("a"), EndKey: []byte("z")},
	})
	require.NoError(t, err)
	require.Len(t, batchLocs, 2)
	require.Equal(t, []byte("k"), batchLocs[0].EndKey)
	require.Equal(t, []byte("k"), batchLocs[1].StartKey)

	loadedRegs, err := view2.LoadRegionsInKeyRange(bo, nil, nil)
	require.NoError(t, err)
	require.Len(t, loadedRegs, 2)
	require.Empty(t, loadedRegs[0].StartKey())
	require.Equal(t, []byte("k"), loadedRegs[0].EndKey())
	require.Equal(t, []byte("k"), loadedRegs[1].StartKey())
	require.Empty(t, loadedRegs[1].EndKey())

	// 3. Interior OnRegionEpochNotMatch (both StartKey and EndKey non-empty) losslessly
	// re-encodes and inserts into shared cache.
	ks1InnerA := codec1.EncodeRegionKey([]byte("c"))
	ks1InnerB := codec1.EncodeRegionKey([]byte("g"))
	rInner1ID, rInner1Peers := cluster.AllocID(), cluster.AllocIDs(2)
	cluster.SplitRaw(regionID, rInner1ID, ks1InnerA, rInner1Peers, rInner1Peers[0])
	rInner2ID, rInner2Peers := cluster.AllocID(), cluster.AllocIDs(2)
	cluster.SplitRaw(rInner1ID, rInner2ID, ks1InnerB, rInner2Peers, rInner2Peers[0])

	// Trigger interior epoch update directly via OnRegionEpochNotMatch for ["c", "g").
	rInner1Meta, _ := cluster.GetRegion(rInner1ID)
	innerCtx, err := view1.GetTiKVRPCContext(bo, ks1Locs[0].Region, kv.ReplicaReadLeader, 0)
	require.NoError(t, err)
	require.NotNil(t, innerCtx)
	retryReq, err = view1.OnRegionEpochNotMatch(bo, innerCtx, []*metapb.Region{
		{
			Id:          rInner1Meta.GetId(),
			StartKey:    []byte("c"),
			EndKey:      []byte("g"),
			RegionEpoch: rInner1Meta.GetRegionEpoch(),
			Peers:       rInner1Meta.GetPeers(),
		},
	})
	require.NoError(t, err)
	require.False(t, retryReq)

	// Verify ["c", "g") is now cached in shared cache and hits via TryLocateKey.
	hitInner := view1.TryLocateKey([]byte("e"))
	require.NotNil(t, hitInner)
	require.Equal(t, rInner1ID, hitInner.Region.GetID())
	require.Equal(t, []byte("c"), hitInner.StartKey)
	require.Equal(t, []byte("g"), hitInner.EndKey)

	// 4. Concurrent lookups from both views + closing view1 keeps shared & view2 alive.
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				l, e := view1.LocateKey(bo, []byte("e"))
				require.NoError(t, e)
				require.Equal(t, rInner1ID, l.Region.GetID())
			}
		}()
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				l, e := view2.LocateKey(bo, []byte("z"))
				require.NoError(t, e)
				require.Equal(t, r2MidID, l.Region.GetID())
			}
		}()
	}
	wg.Wait()

	view1.Close()
	require.False(t, shared.IsBackgroundRunnerClosed(), "closing a keyspace view must not close shared RegionCache")
	locAfterClose, err := view2.LocateKey(bo, []byte("z"))
	require.NoError(t, err)
	require.Equal(t, r2MidID, locAfterClose.Region.GetID())
}

func TestSharedRegionCacheWorkStoreAndOutOfBoundSafety(t *testing.T) {
	mvccStore := mocktikv.MustNewMVCCStore()
	defer func() { _ = mvccStore.Close() }()
	cluster := mocktikv.NewCluster(mvccStore)
	storeIDs, _, regionID, _ := mocktikv.BootstrapWithMultiStores(cluster, 2)
	rawPD := mocktikv.NewPDClient(cluster)
	defer rawPD.Close()

	shared := NewSharedRegionCache(rawPD)
	defer shared.Close()

	ks1PD, codec1 := newAPIv2CodecPDClient(t, nonClosingTestPD{rawPD}, 301, "ks_301")
	ks2PD, codec2 := newAPIv2CodecPDClient(t, nonClosingTestPD{rawPD}, 302, "ks_302")
	view1 := shared.NewKeyspaceView(ks1PD)
	view2 := shared.NewKeyspaceView(ks2PD)

	// Split at ks1 mid, ks2 start, and ks2 mid so ks1 and ks2 own disjoint regions.
	ks1Mid := codec1.EncodeRegionKey([]byte("m"))
	ks2Start, _ := codec2.EncodeRegionRange(nil, nil)
	ks2Mid := codec2.EncodeRegionKey([]byte("k"))

	r1MidID, r1MidPeers := cluster.AllocID(), cluster.AllocIDs(2)
	cluster.SplitRaw(regionID, r1MidID, ks1Mid, r1MidPeers, r1MidPeers[0])
	r2StartID, r2StartPeers := cluster.AllocID(), cluster.AllocIDs(2)
	cluster.SplitRaw(r1MidID, r2StartID, ks2Start, r2StartPeers, r2StartPeers[0])
	r2MidID, r2MidPeers := cluster.AllocID(), cluster.AllocIDs(2)
	cluster.SplitRaw(r2StartID, r2MidID, ks2Mid, r2MidPeers, r2MidPeers[0])

	bo := retry.NewBackofferWithVars(context.Background(), 5000, nil)
	ks1Locs, err := view1.LocateKeyRange(bo, nil, nil)
	require.NoError(t, err)
	require.Len(t, ks1Locs, 2)
	ks2Locs, err := view2.LocateKeyRange(bo, nil, nil)
	require.NoError(t, err)
	require.Len(t, ks2Locs, 2)

	// WorkStore helpers on view1 must only see view1's decoded regions (not ks2's).
	require.Equal(t, 2, view1.CountWorkStoreMatches(storeIDs[0]))
	matches1 := view1.CollectWorkStoreMatches(storeIDs[0])
	require.Len(t, matches1, 2)
	for _, m := range matches1 {
		require.Contains(t, []uint64{ks1Locs[0].Region.GetID(), ks1Locs[1].Region.GetID()}, m.Region.GetID())
	}
	_, complete, resolved := view1.WorkStoreRangeStatus(nil, nil, storeIDs[0])
	require.True(t, complete)
	require.False(t, resolved)

	// Out-of-bound regionID from ks2 passed to view1.GetTiKVRPCContext must return nil
	// instead of leaking raw physical keys from another keyspace.
	rpcCtx, err := view1.GetTiKVRPCContext(bo, ks2Locs[1].Region, kv.ReplicaReadLeader, 0)
	require.NoError(t, err)
	require.Nil(t, rpcCtx)

	// Concurrent LoadRegionsInKeyRange + InvalidateCachedRegion stress test under -race.
	var wg sync.WaitGroup
	for i := 0; i < 6; i++ {
		wg.Add(2)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				regs, e := view1.LoadRegionsInKeyRange(bo, nil, nil)
				require.NoError(t, e)
				require.Len(t, regs, 2)
			}
		}()
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				view1.InvalidateCachedRegion(ks1Locs[0].Region)
				_, _ = view1.LocateKey(bo, []byte("a"))
			}
		}()
	}
	wg.Wait()
}

func TestSharedRegionCacheRegionIsolation(t *testing.T) {
	mvccStore := mocktikv.MustNewMVCCStore()
	defer mvccStore.Close()
	cluster := mocktikv.NewCluster(mvccStore)
	stores, _, first, _ := mocktikv.BootstrapWithMultiStores(cluster, 2)
	rawPD := mocktikv.NewPDClient(cluster)
	defer rawPD.Close()
	root := NewSharedRegionCache(rawPD)
	defer root.Close()
	pd1, codec1 := newAPIv2CodecPDClient(t, rawPD, 101, "ks1")
	pd2, codec2 := newAPIv2CodecPDClient(t, rawPD, 102, "ks2")
	view1, view2 := root.NewKeyspaceView(pd1), root.NewKeyspaceView(pd2)

	// The middle region spans [ks1/m, ks2/k). Each view sees one non-empty boundary.
	middle, peers := cluster.AllocID(), cluster.AllocIDs(2)
	cluster.SplitRaw(first, middle, codec1.EncodeRegionKey([]byte("m")), peers, peers[0])
	last, peers := cluster.AllocID(), cluster.AllocIDs(2)
	cluster.SplitRaw(middle, last, codec2.EncodeRegionKey([]byte("k")), peers, peers[0])
	bo := retry.NewBackoffer(context.Background(), 5000)
	loc, err := view1.LocateKey(bo, []byte("z"))
	require.NoError(t, err)
	require.Equal(t, middle, loc.Region.GetID())
	physical := root.GetCachedRegionWithRLock(loc.Region)
	selector, err := newReplicaSelector(view1, loc.Region, &tikvrpc.Request{Type: tikvrpc.CmdGet})
	require.NoError(t, err)
	require.NotNil(t, selector)
	require.Same(t, physical, selector.region)
	require.Equal(t, []byte("m"), selector.decodedMeta.StartKey)
	require.Empty(t, selector.decodedMeta.EndKey)

	r1 := view1.GetCachedRegionWithRLock(loc.Region)
	require.NotNil(t, r1)
	require.Equal(t, []byte("m"), r1.StartKey())
	require.Empty(t, r1.EndKey())
	r1.StartKey()[0] = 'x'
	r2 := view2.GetCachedRegionWithRLock(loc.Region)
	require.NotNil(t, r2)
	require.Empty(t, r2.StartKey())
	require.Equal(t, []byte("k"), r2.EndKey())
	r2.EndKey()[0] = 'x'

	// The raw codec returns its input slices, so both boundaries must be copied.
	raw := root.NewKeyspaceView(rawPD).GetCachedRegionWithRLock(loc.Region)
	raw.StartKey()[0]++
	raw.EndKey()[0]++
	require.Equal(t, codec1.EncodeRegionKey([]byte("m")), physical.StartKey())
	require.Equal(t, codec2.EncodeRegionKey([]byte("k")), physical.EndKey())
	require.Equal(t, []byte("m"), view1.GetCachedRegionWithRLock(loc.Region).StartKey())
	require.Equal(t, []byte("k"), view2.GetCachedRegionWithRLock(loc.Region).EndKey())

	ks2, err := view2.LocateKey(bo, []byte("z"))
	require.NoError(t, err)
	id := ks2.Region
	require.Nil(t, view1.GetCachedRegionWithRLock(id))
	require.Equal(t, WorkStoreGone, view1.ClassifyWorkStore(id, stores[0]))
	_, ok := view1.WorkStoreMatchOnStore(id, stores[0])
	require.False(t, ok)
	ctx, err := view2.GetTiKVRPCContext(bo, id, kv.ReplicaReadLeader, 0)
	require.NoError(t, err)
	require.NotNil(t, ctx)
	other := ctx.Meta.Peers[1]
	view1.UpdateLeader(id, other, 0)
	require.Equal(t, stores[0], root.GetCachedRegionWithRLock(id).GetLeaderStoreID())
	applied, moved := view1.ApplyLeaderIfOnStore(id, other, stores[0])
	require.False(t, applied)
	require.False(t, moved)
	all, ready := view1.GetAllValidTiFlashStores(id, ctx.Store, nil)
	require.Empty(t, all)
	require.Empty(t, ready)
	flashCtx, detail, err := view1.GetTiFlashRPCContext(bo, id, true, nil)
	require.NoError(t, err)
	require.Nil(t, flashCtx)
	require.Equal(t, TiFlashRPCContextUnavailableCachedRegionMissing, detail.Reason)
	view1.OnSendFail(bo, ctx, true, nil)
	_, err = view1.OnRegionEpochNotMatch(bo, ctx, nil)
	require.NoError(t, err)
	view1.InvalidateCachedRegion(id)
	require.True(t, root.GetCachedRegionWithRLock(id).isValid())
	require.Equal(t, stores[0], view2.GetCachedRegionWithRLock(id).GetLeaderStoreID())

	ks1, err := view1.LocateKey(bo, []byte("a"))
	require.NoError(t, err)
	id = ks1.Region
	leader := root.GetCachedRegionWithRLock(id).GetMeta().Peers[1]
	view1.UpdateLeader(id, leader, 0)
	require.Equal(t, stores[1], root.GetCachedRegionWithRLock(id).GetLeaderStoreID())
	require.Equal(t, stores[1], view1.GetCachedRegionWithRLock(id).GetLeaderStoreID())
	view1.InvalidateCachedRegion(id)
	require.False(t, root.GetCachedRegionWithRLock(id).isValid())
	require.False(t, view1.GetCachedRegionWithRLock(id).isValid())
}

func TestSharedRegionCacheForeignBucketRefresh(t *testing.T) {
	rawPD := mocktikv.NewPDClient(nil)
	defer rawPD.Close()
	pd1, _ := newAPIv2CodecPDClient(t, rawPD, 101, "ks1")
	_, codec2 := newAPIv2CodecPDClient(t, rawPD, 102, "ks2")
	root := NewTestRegionCache()
	var calls atomic.Int32
	root.pdClient = &inspectedPDClient{
		getRegionByID: func(context.Context, pd.Client, uint64, ...opt.GetRegionOption) (*router.Region, error) {
			calls.Add(1)
			return nil, nil
		},
	}
	start, end := codec2.EncodeRegionRange(nil, nil)
	r := &Region{meta: &metapb.Region{Id: 1, StartKey: start, EndKey: end}}
	r.setStore(&regionStore{})
	root.mu.regions[r.VerID()] = r

	view := root.NewKeyspaceView(pd1)
	view.UpdateBucketsIfNeeded(r.VerID(), 0, 1)
	view.OnBucketVersionNotMatch(&RPCContext{Region: r.VerID()}, 1, nil)
	root.Close() // Wait for any scheduled refresh to finish.
	require.Zero(t, calls.Load())
}

func TestSharedRegionCacheGCRevalidation(t *testing.T) {
	for _, name := range []string{"replace", "renew"} {
		t.Run(name, func(t *testing.T) {
			replace := name == "replace"
			c := NewTestRegionCache()
			defer c.Close()
			now := time.Now()
			old := &Region{meta: &metapb.Region{Id: 1, RegionEpoch: &metapb.RegionEpoch{Version: 1}}, ttl: now.Unix() - 1}
			old.setStore(&regionStore{})
			require.True(t, c.insertRegionToCache(old, false, false))
			fresh := old
			hook := func(item *btreeItem) {
				if item.cachedRegion != old {
					return
				}
				c.mu.Lock()
				defer c.mu.Unlock()
				if replace {
					fresh = &Region{meta: &metapb.Region{Id: 2, RegionEpoch: &metapb.RegionEpoch{Version: 2}}, ttl: now.Unix() + 60}
					fresh.setStore(&regionStore{})
					require.True(t, c.insertRegionToCache(fresh, false, false))
				} else {
					atomic.StoreInt64(&old.ttl, now.Unix()+60)
				}
			}
			previous := gcScanItemHook.Swap(&hook)
			defer gcScanItemHook.Store(previous)
			c.gcRoundFunc(1)(t.Context(), now)
			if replace {
				require.NotContains(t, c.mu.regions, old.VerID())
			}
			require.Same(t, fresh, c.mu.regions[fresh.VerID()])
			require.Same(t, fresh, c.mu.sorted.SearchByKey(nil, false))
		})
	}
}

func TestSharedRegionCacheCapacity(t *testing.T) {
	mvcc := mocktikv.MustNewMVCCStore()
	defer mvcc.Close()
	cluster := mocktikv.NewCluster(mvcc)
	_, _, id := mocktikv.BootstrapWithSingleStore(cluster)
	for i := 1; i < 64; i++ {
		next, peer := cluster.AllocID(), cluster.AllocID()
		cluster.SplitRaw(id, next, []byte{byte(i)}, []uint64{peer}, peer)
		id = next
	}
	raw := mocktikv.NewPDClient(cluster)
	defer raw.Close()
	c := NewSharedRegionCache(raw, WithMaxCachedRegions(16))
	defer c.Close()
	bo := retry.NewBackofferWithVars(context.Background(), 5000, nil)
	for i := range 128 {
		key := []byte{byte(i % 64)}
		loc, err := c.LocateKey(bo, key)
		require.NoError(t, err)
		require.True(t, loc.Contains(key))
		func() {
			c.mu.RLock()
			defer c.mu.RUnlock()
			require.Equal(t, min(i+1, 16), c.mu.sorted.b.Len())
			require.Len(t, c.mu.regions, c.mu.sorted.b.Len())
			require.Len(t, c.mu.latestVersions, c.mu.sorted.b.Len())
			require.Same(t, c.mu.regions[loc.Region], c.mu.sorted.SearchByKey(key, false))
			require.NotNil(t, c.mu.regions[loc.Region])
		}()
	}
}

func TestSharedRegionCacheAdaptiveGC(t *testing.T) {
	c := NewTestRegionCache()
	defer c.Close()
	count := 2 * int(regionCacheTTLSec)
	for i := range count {
		r := &Region{meta: &metapb.Region{
			Id: uint64(i + 1), StartKey: fmt.Appendf(nil, "%08d", i), EndKey: fmt.Appendf(nil, "%08d", i+1),
		}}
		require.True(t, c.insertRegionToCache(r, false, false))
	}
	c.gcRoundFunc(1)(t.Context(), time.Now())
	require.Len(t, c.mu.regions, count-2)
	require.Equal(t, count-2, c.mu.sorted.b.Len())
}

func TestSharedRegionCacheSampledEviction(t *testing.T) {
	mu := newRegionIndexMu(nil, 32)
	base := time.Now().Add(time.Hour).Unix()
	insert := func(i byte, ttl int64) *Region {
		r := &Region{ttl: ttl, meta: &metapb.Region{Id: uint64(i) + 1, StartKey: []byte{i}, EndKey: []byte{i + 1}}}
		require.True(t, mu.insertRegionToCache(r, false, false))
		return r
	}
	hot := insert(0, base)
	for i := byte(1); i < 32; i++ {
		insert(i, base+100)
	}
	require.True(t, hot.checkRegionCacheTTL(base))
	first := mu.sorted.SearchByKey([]byte{12}, false)
	second := mu.sorted.SearchByKey([]byte{23}, false)
	atomic.StoreInt64(&first.ttl, base+1)
	atomic.StoreInt64(&second.ttl, base+2)
	insert(32, base+300)
	require.NotContains(t, mu.regions, first.VerID())
	require.Equal(t, []byte{15}, mu.evictionCursor)
	insert(33, base+300)
	require.NotContains(t, mu.regions, second.VerID())
	require.Equal(t, []byte{30}, mu.evictionCursor)
	expired := mu.sorted.SearchByKey([]byte{3}, false)
	atomic.StoreInt64(&expired.ttl, 0)
	insert(34, base+300)
	require.NotContains(t, mu.regions, expired.VerID())
	require.Equal(t, []byte{3}, mu.evictionCursor)
	require.Same(t, hot, mu.regions[hot.VerID()])
}

func TestSharedRegionCacheViewBounds(t *testing.T) {
	raw := mocktikv.NewPDClient(mocktikv.NewCluster(nil))
	defer raw.Close()
	root := NewTestRegionCache()
	defer root.Close()
	pdClient, codec := newAPIv2CodecPDClient(t, raw, 42, "ks")
	view := root.NewKeyspaceView(pdClient)
	start, end := codec.EncodeRegionRange(nil, nil)
	middle := codec.EncodeRegionKey([]byte("k"))
	for _, lo := range [][]byte{nil, start, middle, end} {
		for _, hi := range [][]byte{nil, start, middle, end} {
			r := &Region{meta: &metapb.Region{StartKey: lo, EndKey: hi}}
			_, _, err := codec.DecodeRegionRange(lo, hi)
			require.Equal(t, err == nil, view.regionBelongsToView(r), "%x..%x", lo, hi)
			require.Zero(t, testing.AllocsPerRun(100, func() { view.regionBelongsToView(r) }))
		}
	}
}
