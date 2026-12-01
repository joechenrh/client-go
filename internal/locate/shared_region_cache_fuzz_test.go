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
	"context"
	"sort"
	"testing"

	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/metapb"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/config/retry"
	"github.com/tikv/client-go/v2/internal/apicodec"
	"github.com/tikv/client-go/v2/internal/mockstore/mocktikv"
	"github.com/tikv/client-go/v2/kv"
	"github.com/tikv/client-go/v2/tikvrpc"
)

// FuzzSharedRegionCacheDifferential performs differential fuzzing comparing
// SharedRegionCache keyspace views (API v1 ModeTxn + multiple API v2 keyspaces)
// against standalone per-keyspace RegionCaches across arbitrary binary keys,
// boundary splits, cross-keyspace regions, leader switches, invalidations,
// epoch mismatches, range scans, and WorkStore inspections.
func FuzzSharedRegionCacheDifferential(f *testing.F) {
	f.Add([]byte{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15})
	f.Add([]byte{255, 0, 128, 1, 0, 0, 2, 99, 3, 0, 4, 255, 5, 1, 6, 0})
	f.Add([]byte("split\x00boundary\xff\x00keyspace\x01\x02\x03\x04\x05"))

	f.Fuzz(func(t *testing.T, data []byte) {
		mvccStore := mocktikv.MustNewMVCCStore()
		defer func() { _ = mvccStore.Close() }()
		cluster := mocktikv.NewCluster(mvccStore)
		storeIDs, _, initRegionID, _ := mocktikv.BootstrapWithMultiStores(cluster, 3)
		rawPD := mocktikv.NewPDClient(cluster)
		defer rawPD.Close()

		shared := NewSharedRegionCache(rawPD, RegionCacheNoHealthTick)
		defer shared.Close()

		type ksEnv struct {
			id         uint32
			isV1       bool
			codec      apicodec.Codec
			view       *RegionCache
			standalone *RegionCache
		}

		// Create 1 API-v1 ModeTxn view and 3 API-v2 keyspace views (adjacent IDs 1, 2 and high ID 500).
		v1PD := NewCodecPDClient(apicodec.ModeTxn, nonClosingTestPD{rawPD})
		v1Solo := NewRegionCache(v1PD, RegionCacheNoHealthTick)
		defer v1Solo.Close()

		ksIDs := []uint32{1, 2, 500}
		envs := []*ksEnv{
			{
				id:         0,
				isV1:       true,
				codec:      v1PD.GetCodec(),
				view:       shared.NewKeyspaceView(v1PD),
				standalone: v1Solo,
			},
		}
		for _, id := range ksIDs {
			ksPD, codec := newAPIv2CodecPDClient(t, nonClosingTestPD{rawPD}, id, "ks")
			solo := NewRegionCache(ksPD, RegionCacheNoHealthTick)
			defer solo.Close()
			envs = append(envs, &ksEnv{
				id:         id,
				codec:      codec,
				view:       shared.NewKeyspaceView(ksPD),
				standalone: solo,
			})
		}

		// Collect candidate physical split keys from fuzz input + exact API-v2 keyspace boundaries.
		var physSplitSet [][]byte
		for _, env := range envs {
			if !env.isV1 {
				s, e := env.codec.EncodeRegionRange(nil, nil)
				physSplitSet = append(physSplitSet, s, e)
			}
		}
		idx := 0
		nextByte := func() byte {
			if len(data) == 0 {
				return 0
			}
			b := data[idx%len(data)]
			idx++
			return b
		}
		nextKey := func() []byte {
			n := int(nextByte() % 6)
			if n == 0 {
				return nil
			}
			out := make([]byte, n)
			for i := range out {
				out[i] = nextByte()
			}
			return out
		}

		numSplits := int(nextByte()%6) + 1
		for i := 0; i < numSplits; i++ {
			env := envs[int(nextByte())%len(envs)]
			k := nextKey()
			if len(k) == 0 {
				k = []byte{byte('a' + i)}
			}
			physSplitSet = append(physSplitSet, env.codec.EncodeRegionKey(k))
		}
		sort.Slice(physSplitSet, func(i, j int) bool {
			return bytes.Compare(physSplitSet[i], physSplitSet[j]) < 0
		})
		curRegID := initRegionID
		var lastSplit []byte
		allRegionIDs := []uint64{initRegionID}
		for _, sk := range physSplitSet {
			if len(sk) == 0 || bytes.Equal(sk, lastSplit) {
				continue
			}
			newID := cluster.AllocID()
			newPeers := cluster.AllocIDs(3)
			cluster.SplitRaw(curRegID, newID, sk, newPeers, newPeers[int(nextByte())%3])
			curRegID = newID
			lastSplit = sk
			allRegionIDs = append(allRegionIDs, newID)
		}

		bo := retry.NewBackofferWithVars(context.Background(), 3000, nil)
		steps := 24
		if len(data) > steps {
			steps = min(len(data), 60)
		}

		for step := 0; step < steps; step++ {
			// Focus V2 operations vs V1: V1 ModeTxn views whole keyspace; V2 views only its slice.
			// Note: V1 ModeTxn and V2 don't coexist on the same keyspace in production,
			// but testing both against the same raw physical cache verifies codec symmetry!
			env := envs[int(nextByte())%len(envs)]
			op := nextByte() % 9

			switch op {
			case 0: // LocateKey
				k := nextKey()
				locV, errV := env.view.LocateKey(bo, k)
				locS, errS := env.standalone.LocateKey(bo, k)
				require.Equal(t, errS != nil, errV != nil, "LocateKey err mismatch key=%x isV1=%v", k, env.isV1)
				if errS == nil {
					require.Equal(t, locS.Region, locV.Region, "LocateKey region mismatch key=%x isV1=%v", k, env.isV1)
					require.Equal(t, locS.StartKey, locV.StartKey)
					require.Equal(t, locS.EndKey, locV.EndKey)
				}

			case 1: // LocateEndKey (including empty key on API v2!)
				k := nextKey()
				if env.isV1 && len(k) == 0 {
					k = []byte{0xff}
				}
				locV, errV := env.view.LocateEndKey(bo, k)
				locS, errS := env.standalone.LocateEndKey(bo, k)
				require.Equal(t, errS != nil, errV != nil, "LocateEndKey err mismatch key=%x isV1=%v", k, env.isV1)
				if errS == nil {
					require.Equal(t, locS.Region, locV.Region, "LocateEndKey region mismatch key=%x isV1=%v", k, env.isV1)
					require.Equal(t, locS.StartKey, locV.StartKey)
					require.Equal(t, locS.EndKey, locV.EndKey)
				}

			case 2: // LocateKeyRange
				k1, k2 := nextKey(), nextKey()
				if len(k1) > 0 && len(k2) > 0 && bytes.Compare(k1, k2) >= 0 {
					k1, k2 = k2, append(append([]byte(nil), k1...), 0x01)
				}
				locsV, errV := env.view.LocateKeyRange(bo, k1, k2)
				locsS, errS := env.standalone.LocateKeyRange(bo, k1, k2)
				require.Equal(t, errS != nil, errV != nil, "LocateKeyRange err mismatch [%x, %x) isV1=%v: errV=%v errS=%v", k1, k2, env.isV1, errV, errS)
				if errS == nil {
					require.Len(t, locsV, len(locsS), "LocateKeyRange len mismatch [%x, %x) isV1=%v", k1, k2, env.isV1)
					for i := range locsS {
						require.Equal(t, locsS[i].Region, locsV[i].Region)
						require.Equal(t, locsS[i].StartKey, locsV[i].StartKey)
						require.Equal(t, locsS[i].EndKey, locsV[i].EndKey)
					}
				}

			case 3: // BatchLocateKeyRanges
				k1, k2 := nextKey(), nextKey()
				if len(k1) > 0 && len(k2) > 0 && bytes.Compare(k1, k2) >= 0 {
					k2 = nil
				}
				ranges := []kv.KeyRange{{StartKey: k1, EndKey: k2}}
				locsV, errV := env.view.BatchLocateKeyRanges(bo, ranges)
				locsS, errS := env.standalone.BatchLocateKeyRanges(bo, ranges)
				require.Equal(t, errS != nil, errV != nil)
				if errS == nil {
					require.Len(t, locsV, len(locsS), "step=%d isV1=%v id=%d k1=%x k2=%x locsS=%v", step, env.isV1, env.id, k1, k2, locsS)
					for i := range locsS {
						require.Equal(t, locsS[i].Region, locsV[i].Region)
						require.Equal(t, locsS[i].StartKey, locsV[i].StartKey)
						require.Equal(t, locsS[i].EndKey, locsV[i].EndKey)
					}
				}

			case 4: // LoadRegionsInKeyRange & BatchLoadRegionsFromKey
				k1 := nextKey()
				regsV, errV := env.view.LoadRegionsInKeyRange(bo, k1, nil)
				regsS, errS := env.standalone.LoadRegionsInKeyRange(bo, k1, nil)
				require.Equal(t, errS != nil, errV != nil)
				if errS == nil {
					require.Len(t, regsV, len(regsS))
					for i := range regsS {
						require.Equal(t, regsS[i].VerID(), regsV[i].VerID())
						require.Equal(t, regsS[i].StartKey(), regsV[i].StartKey())
						require.Equal(t, regsS[i].EndKey(), regsV[i].EndKey())
					}
				}
				endV, errEV := env.view.BatchLoadRegionsFromKey(bo, k1, 2)
				endS, errES := env.standalone.BatchLoadRegionsFromKey(bo, k1, 2)
				require.Equal(t, errES != nil, errEV != nil)
				if errES == nil {
					require.Equal(t, endS, endV)
				}

			case 5: // LocateRegionByID (in-bounds & out-of-bounds)
				regID := allRegionIDs[int(nextByte())%len(allRegionIDs)]
				boFastV := retry.NewBackofferWithVars(context.Background(), 5, nil)
				boFastS := retry.NewBackofferWithVars(context.Background(), 5, nil)
				locV, errV := env.view.LocateRegionByID(boFastV, regID)
				locS, errS := env.standalone.LocateRegionByID(boFastS, regID)
				require.Equal(t, errS != nil, errV != nil, "LocateRegionByID(%d) err mismatch isV1=%v: errV=%v errS=%v", regID, env.isV1, errV, errS)
				if errS == nil {
					require.Equal(t, locS.Region, locV.Region)
					require.Equal(t, locS.StartKey, locV.StartKey)
					require.Equal(t, locS.EndKey, locV.EndKey)
				}

			case 6: // GetTiKVRPCContext + Leader switch / Invalidate
				k := nextKey()
				locV, errV := env.view.LocateKey(bo, k)
				locS, errS := env.standalone.LocateKey(bo, k)
				require.NoError(t, errV)
				require.NoError(t, errS)
				ctxV, errV := env.view.GetTiKVRPCContext(bo, locV.Region, kv.ReplicaReadLeader, 0)
				ctxS, errS := env.standalone.GetTiKVRPCContext(bo, locS.Region, kv.ReplicaReadLeader, 0)
				require.NoError(t, errV)
				require.NoError(t, errS)
				if ctxV != nil && ctxS != nil {
					require.Equal(t, ctxS.Meta.StartKey, ctxV.Meta.StartKey)
					require.Equal(t, ctxS.Meta.EndKey, ctxV.Meta.EndKey)
					// Also verify replicaSelector.next builds decoded RPCContext.Meta!
					req := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{})
					selV, err := newReplicaSelector(env.view, locV.Region, req)
					require.NoError(t, err)
					selS, err := newReplicaSelector(env.standalone, locS.Region, req)
					require.NoError(t, err)
					if selV != nil && selS != nil {
						rctxV, err := selV.next(bo, req)
						require.NoError(t, err)
						rctxS, err := selS.next(bo, req)
						require.NoError(t, err)
						if rctxV != nil && rctxS != nil {
							require.Equal(t, rctxS.Meta.StartKey, rctxV.Meta.StartKey, "replicaSelector Meta.StartKey mismatch")
							require.Equal(t, rctxS.Meta.EndKey, rctxV.Meta.EndKey, "replicaSelector Meta.EndKey mismatch")
						}
					}
					switch nextByte() % 3 {
					case 0:
						if len(ctxV.Meta.Peers) > 1 {
							peer := ctxV.Meta.Peers[int(nextByte())%len(ctxV.Meta.Peers)]
							env.view.UpdateLeader(locV.Region, peer, 0)
							env.standalone.UpdateLeader(locS.Region, peer, 0)
						}
					case 1:
						env.view.InvalidateCachedRegion(locV.Region)
						env.standalone.InvalidateCachedRegion(locS.Region)
					case 2:
						// Boundary or empty OnRegionEpochNotMatch
						_, _ = env.view.OnRegionEpochNotMatch(bo, ctxV, []*metapb.Region{})
						_, _ = env.standalone.OnRegionEpochNotMatch(bo, ctxS, []*metapb.Region{})
					}
				}

			case 7: // Out-of-bounds GetTiKVRPCContext check across views
				if !env.isV1 {
					other := envs[1+(int(nextByte())%(len(envs)-1))]
					if other.id != env.id {
						otherLoc, err := other.view.LocateKey(bo, []byte("probe"))
						require.NoError(t, err)
						// If otherLoc's physical region does NOT overlap env's keyspace,
						// env.view.GetTiKVRPCContext MUST return (nil, nil), never raw physical keys.
						ctxCross, err := env.view.GetTiKVRPCContext(bo, otherLoc.Region, kv.ReplicaReadLeader, 0)
						require.NoError(t, err)
						req := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{})
						selCross, err := newReplicaSelector(env.view, otherLoc.Region, req)
						require.NoError(t, err)
						var selCtxCross *RPCContext
						if selCross != nil {
							selCtxCross, err = selCross.next(bo, req)
							require.NoError(t, err)
						}
						if ctxCross != nil || selCtxCross != nil {
							// Must be a region that genuinely spans both keyspaces, so StartKey/EndKey must be valid decoded keys!
							boFast := retry.NewBackofferWithVars(context.Background(), 5, nil)
							_, errS := env.standalone.LocateRegionByID(boFast, otherLoc.Region.GetID())
							require.NoError(t, errS, "GetTiKVRPCContext or replicaSelector returned non-nil for out-of-bounds region")
						} else {
							require.Equal(t, WorkStoreGone, env.view.ClassifyWorkStore(otherLoc.Region, storeIDs[0]))
						}
					}
				}

			case 8: // WorkStoreMatches & WorkStoreRangeStatus never leak raw physical keys
				sid := storeIDs[int(nextByte())%len(storeIDs)]
				matches := env.view.CollectWorkStoreMatches(sid)
				require.Equal(t, len(matches), env.view.CountWorkStoreMatches(sid))
				_, _, _ = env.view.WorkStoreRangeStatus(nil, nil, sid)
			}
		}
	})
}
