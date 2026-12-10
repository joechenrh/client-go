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

package client

import (
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/pingcap/kvproto/pkg/coprocessor"
	"github.com/pingcap/kvproto/pkg/errorpb"
	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/tikvpb"
	"github.com/stretchr/testify/require"
	"github.com/tikv/client-go/v2/config"
	"github.com/tikv/client-go/v2/tikvrpc"
)

func TestFlatRPCDirectWireEncodingMatchesProto(t *testing.T) {
	ctxPb := kvrpcpb.Context{RegionId: 42}
	cases := []*tikvrpc.Request{
		tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: []byte("k1"), Version: 100}, ctxPb),
		tikvrpc.NewRequest(tikvrpc.CmdScan, &kvrpcpb.ScanRequest{StartKey: []byte("a"), Limit: 10}, ctxPb),
		tikvrpc.NewRequest(tikvrpc.CmdPrewrite, &kvrpcpb.PrewriteRequest{PrimaryLock: []byte("p"), StartVersion: 10}, ctxPb),
		tikvrpc.NewRequest(tikvrpc.CmdCommit, &kvrpcpb.CommitRequest{Keys: [][]byte{[]byte("p")}, StartVersion: 10, CommitVersion: 20}, ctxPb),
		tikvrpc.NewRequest(tikvrpc.CmdCleanup, &kvrpcpb.CleanupRequest{Key: []byte("p"), StartVersion: 10}, ctxPb),
		tikvrpc.NewRequest(tikvrpc.CmdBatchGet, &kvrpcpb.BatchGetRequest{Keys: [][]byte{[]byte("k1"), []byte("k2")}, Version: 99}, ctxPb),
		tikvrpc.NewRequest(tikvrpc.CmdBatchRollback, &kvrpcpb.BatchRollbackRequest{Keys: [][]byte{[]byte("k1")}, StartVersion: 10}, ctxPb),
		tikvrpc.NewRequest(tikvrpc.CmdScanLock, &kvrpcpb.ScanLockRequest{MaxVersion: 50}, ctxPb),
		tikvrpc.NewRequest(tikvrpc.CmdResolveLock, &kvrpcpb.ResolveLockRequest{StartVersion: 10, CommitVersion: 20}, ctxPb),
		tikvrpc.NewRequest(tikvrpc.CmdGC, &kvrpcpb.GCRequest{SafePoint: 30}, ctxPb),
		tikvrpc.NewRequest(tikvrpc.CmdDeleteRange, &kvrpcpb.DeleteRangeRequest{StartKey: []byte("a"), EndKey: []byte("z")}, ctxPb),
		tikvrpc.NewRequest(tikvrpc.CmdRawGet, &kvrpcpb.RawGetRequest{Key: []byte("rk")}, ctxPb),
		tikvrpc.NewRequest(tikvrpc.CmdRawBatchGet, &kvrpcpb.RawBatchGetRequest{Keys: [][]byte{[]byte("rk")}}, ctxPb),
		tikvrpc.NewRequest(tikvrpc.CmdRawPut, &kvrpcpb.RawPutRequest{Key: []byte("rk"), Value: []byte("rv")}, ctxPb),
		tikvrpc.NewRequest(tikvrpc.CmdRawBatchPut, &kvrpcpb.RawBatchPutRequest{}, ctxPb),
		tikvrpc.NewRequest(tikvrpc.CmdRawDelete, &kvrpcpb.RawDeleteRequest{Key: []byte("rk")}, ctxPb),
		tikvrpc.NewRequest(tikvrpc.CmdRawBatchDelete, &kvrpcpb.RawBatchDeleteRequest{Keys: [][]byte{[]byte("rk")}}, ctxPb),
		tikvrpc.NewRequest(tikvrpc.CmdRawScan, &kvrpcpb.RawScanRequest{StartKey: []byte("a"), Limit: 5}, ctxPb),
		tikvrpc.NewRequest(tikvrpc.CmdRawDeleteRange, &kvrpcpb.RawDeleteRangeRequest{StartKey: []byte("a"), EndKey: []byte("b")}, ctxPb),
		tikvrpc.NewRequest(tikvrpc.CmdCop, &coprocessor.Request{Tp: 103, Data: []byte("dag")}, ctxPb),
		tikvrpc.NewRequest(tikvrpc.CmdPessimisticLock, &kvrpcpb.PessimisticLockRequest{PrimaryLock: []byte("pk"), StartVersion: 10, ForUpdateTs: 15}, ctxPb),
		tikvrpc.NewRequest(tikvrpc.CmdPessimisticRollback, &kvrpcpb.PessimisticRollbackRequest{StartVersion: 10, ForUpdateTs: 15}, ctxPb),
		tikvrpc.NewRequest(tikvrpc.CmdCheckTxnStatus, &kvrpcpb.CheckTxnStatusRequest{PrimaryKey: []byte("pk"), LockTs: 10}, ctxPb),
		tikvrpc.NewRequest(tikvrpc.CmdTxnHeartBeat, &kvrpcpb.TxnHeartBeatRequest{PrimaryLock: []byte("pk"), StartVersion: 10}, ctxPb),
		tikvrpc.NewRequest(tikvrpc.CmdCheckSecondaryLocks, &kvrpcpb.CheckSecondaryLocksRequest{StartVersion: 10}, ctxPb),
		tikvrpc.NewRequest(tikvrpc.CmdFlashbackToVersion, &kvrpcpb.FlashbackToVersionRequest{Version: 5}, ctxPb),
		tikvrpc.NewRequest(tikvrpc.CmdPrepareFlashbackToVersion, &kvrpcpb.PrepareFlashbackToVersionRequest{StartTs: 6}, ctxPb),
		tikvrpc.NewRequest(tikvrpc.CmdFlush, &kvrpcpb.FlushRequest{StartTs: 10}, ctxPb),
		tikvrpc.NewRequest(tikvrpc.CmdBufferBatchGet, &kvrpcpb.BufferBatchGetRequest{Keys: [][]byte{[]byte("k")}, Version: 10}, ctxPb),
		tikvrpc.NewRequest(tikvrpc.CmdGetHealthFeedback, &kvrpcpb.GetHealthFeedbackRequest{}, ctxPb),
		tikvrpc.NewRequest(tikvrpc.CmdBroadcastTxnStatus, &kvrpcpb.BroadcastTxnStatusRequest{TxnStatus: []*kvrpcpb.TxnStatus{{StartTs: 1, CommitTs: 2}}}, ctxPb),
		tikvrpc.NewRequest(tikvrpc.CmdEmpty, &tikvpb.BatchCommandsEmptyRequest{TestId: 7}, ctxPb),
	}

	var wire []byte
	var ids []uint64
	expected := &tikvpb.BatchCommandsRequest{ClientSendTimeNs: 123456789}
	for idx, r := range cases {
		tikvrpc.AttachContext(r, r.Context)
		bufPtr, n, ok, err := encodeFlatRequestEntry(r)
		require.NoError(t, err)
		require.True(t, ok, "type %v should be supported", r.Type)
		wire = append(wire, (*bufPtr)[:n]...)
		globalEncodedMsgDataPool.Put(bufPtr)

		id := uint64(idx + 1)
		ids = append(ids, id)
		expected.RequestIds = append(expected.RequestIds, id)
		expected.Requests = append(expected.Requests, r.ToBatchCommandsRequest())
	}
	wire = appendFlatBatchFooter(wire, ids, expected.ClientSendTimeNs)

	var decoded tikvpb.BatchCommandsRequest
	require.NoError(t, decoded.Unmarshal(wire))
	require.Equal(t, expected.RequestIds, decoded.RequestIds)
	require.Equal(t, expected.ClientSendTimeNs, decoded.ClientSendTimeNs)
	require.Equal(t, expected.Requests, decoded.Requests)
}

func TestFlatRPCBatchWriteLimit(t *testing.T) {
	if !flatIOBatch {
		t.Skip("coalescing disabled")
	}
	ln, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	require.NoError(t, err)
	defer ln.Close()
	tc, err := net.DialTCP("tcp", nil, ln.Addr().(*net.TCPAddr))
	require.NoError(t, err)
	peer, err := ln.AcceptTCP()
	require.NoError(t, err)
	defer peer.Close()
	fc := &flatTCPConn{tcpConn: tc, maxBatchSize: 256, sendCh: make(chan *flatCall, 3), closed: make(chan struct{})}
	defer fc.Close()
	for id := range 3 {
		key := make([]byte, 100*1024)
		key[0] = byte(id)
		req := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: key})
		buf, n, supported, err := encodeFlatRequestEntry(req)
		require.NoError(t, err)
		require.True(t, supported)
		call := acquireFlatCall()
		call.wireBuf, call.wireLen = buf, n
		fc.sendCh <- call
	}
	go fc.sendLoop()
	require.NoError(t, peer.SetReadDeadline(time.Now().Add(5*time.Second)))
	var nextKey byte
	for _, want := range []int{2, 1} {
		var size uint32
		require.NoError(t, binary.Read(peer, binary.LittleEndian, &size))
		require.LessOrEqual(t, size+4, uint32(256*1024))
		frame := make([]byte, size)
		_, err := io.ReadFull(peer, frame)
		require.NoError(t, err)
		var batch tikvpb.BatchCommandsRequest
		require.NoError(t, batch.Unmarshal(frame))
		require.Len(t, batch.Requests, want)
		for _, entry := range batch.Requests {
			require.Equal(t, nextKey, entry.GetGet().Key[0])
			nextKey++
		}
	}
}

func TestFlatRPCRoundTripSyncAndAsync(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	defer ln.Close()

	flatPort := ln.Addr().(*net.TCPAddr).Port
	origOffset := flatRPCPortOffset
	flatRPCPortOffset = 1000
	defer func() { flatRPCPortOffset = origOffset }()
	require.Greater(t, flatPort, 1000)
	fakeGrpcAddr := net.JoinHostPort("127.0.0.1", itoaTest(flatPort-1000))

	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				var magic [8]byte
				if _, err := io.ReadFull(conn, magic[:]); err != nil {
					return
				}
				if string(magic[:]) != flatRPCMagic {
					return
				}
				_, _ = conn.Write([]byte(flatRPCMagic))
				var lenBuf [4]byte
				for {
					if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
						return
					}
					n := binary.LittleEndian.Uint32(lenBuf[:])
					buf := make([]byte, n)
					if _, err := io.ReadFull(conn, buf); err != nil {
						return
					}
					var breq tikvpb.BatchCommandsRequest
					if err := breq.Unmarshal(buf); err != nil {
						return
					}
					var bresp tikvpb.BatchCommandsResponse
					bresp.TransportLayerLoad = 77
					for i, id := range breq.RequestIds {
						g := breq.Requests[i].GetGet()
						bresp.RequestIds = append(bresp.RequestIds, id)
						bresp.Responses = append(bresp.Responses, &tikvpb.BatchCommandsResponse_Response{
							Cmd: &tikvpb.BatchCommandsResponse_Response_Get{
								Get: &kvrpcpb.GetResponse{Value: append([]byte("val:"), g.GetKey()...)},
							},
						})
					}
					out, _ := bresp.Marshal()
					var outFrame [4]byte
					binary.LittleEndian.PutUint32(outFrame[:], uint32(len(out)))
					_, _ = conn.Write(outFrame[:])
					_, _ = conn.Write(out)
				}
			}(c)
		}
	}()

	var load uint64
	var listener atomic.Pointer[ClientEventListener]
	cfg := config.DefaultConfig().TiKVClient
	pool := tryNewFlatRPCPool(fakeGrpcAddr, 2, cfg, time.Second, &load, &listener)
	require.NotNil(t, pool)
	defer pool.Close()

	var wg sync.WaitGroup
	for g := 0; g < 16; g++ {
		wg.Add(1)
		go func(gid int) {
			defer wg.Done()
			key := []byte("k" + itoaTest(gid))
			req := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: key, Version: 1}, kvrpcpb.Context{})
			tikvrpc.AttachContext(req, req.Context)
			resp, handled, err := pool.sendSync(context.Background(), req, 5*time.Second)
			require.NoError(t, err)
			require.True(t, handled)
			require.Equal(t, append([]byte("val:"), key...), resp.Resp.(*kvrpcpb.GetResponse).Value)
		}(g)
	}
	wg.Wait()
	require.Equal(t, uint64(77), atomic.LoadUint64(&load))

	doneAsync := make(chan *tikvrpc.Response, 1)
	req := tikvrpc.NewRequest(tikvrpc.CmdGet, &kvrpcpb.GetRequest{Key: []byte("async"), Version: 1}, kvrpcpb.Context{})
	tikvrpc.AttachContext(req, req.Context)
	ok := pool.sendAsync(context.Background(), req, func(resp *tikvrpc.Response, err error) {
		require.NoError(t, err)
		doneAsync <- resp
	})
	require.True(t, ok)
	asyncResp := <-doneAsync
	require.Equal(t, []byte("val:async"), asyncResp.Resp.(*kvrpcpb.GetResponse).Value)
}

func itoaTest(v int) string {
	return net.JoinHostPort("", "")[:0] + func() string {
		if v == 0 {
			return "0"
		}
		var b [20]byte
		i := len(b)
		for v > 0 {
			i--
			b[i] = byte('0' + v%10)
			v /= 10
		}
		return string(b[i:])
	}()
}

func TestFlatRPCResponseDecoding(t *testing.T) {
	d := flatTestExecDetails()
	for _, tc := range []struct {
		env tikvpb.BatchCommandsResponse_Response
		hot bool
	}{
		{tikvpb.BatchCommandsResponse_Response{Cmd: &tikvpb.BatchCommandsResponse_Response_Get{Get: &kvrpcpb.GetResponse{Value: []byte("v"), NotFound: true, CommitTs: 99, ExecDetailsV2: d}}}, true},
		{tikvpb.BatchCommandsResponse_Response{Cmd: &tikvpb.BatchCommandsResponse_Response_BatchGet{BatchGet: &kvrpcpb.BatchGetResponse{Pairs: []*kvrpcpb.KvPair{{Key: []byte("k"), Value: []byte("v"), CommitTs: 3}, {}}, ExecDetailsV2: d}}}, true},
		{tikvpb.BatchCommandsResponse_Response{Cmd: &tikvpb.BatchCommandsResponse_Response_PessimisticLock{PessimisticLock: &kvrpcpb.PessimisticLockResponse{Value: []byte("v"), Values: [][]byte{{}, []byte("v")}, NotFounds: []bool{true, false}, CommitTs: 42, ExecDetailsV2: d}}}, true},
		{tikvpb.BatchCommandsResponse_Response{Cmd: &tikvpb.BatchCommandsResponse_Response_Prewrite{Prewrite: &kvrpcpb.PrewriteResponse{MinCommitTs: 13, OnePcCommitTs: 44, ExecDetailsV2: d}}}, true},
		{tikvpb.BatchCommandsResponse_Response{Cmd: &tikvpb.BatchCommandsResponse_Response_Commit{Commit: &kvrpcpb.CommitResponse{CommitVersion: 82, ExecDetailsV2: d}}}, true},
		{tikvpb.BatchCommandsResponse_Response{Cmd: &tikvpb.BatchCommandsResponse_Response_PessimisticRollback{PessimisticRollback: &kvrpcpb.PessimisticRollbackResponse{ExecDetailsV2: d}}}, true},
		{tikvpb.BatchCommandsResponse_Response{Cmd: &tikvpb.BatchCommandsResponse_Response_Get{Get: &kvrpcpb.GetResponse{Error: &kvrpcpb.KeyError{Abort: "abort"}}}}, false},
		{tikvpb.BatchCommandsResponse_Response{Cmd: &tikvpb.BatchCommandsResponse_Response_Prewrite{Prewrite: &kvrpcpb.PrewriteResponse{RegionError: &errorpb.Error{Message: "region"}}}}, false},
		{tikvpb.BatchCommandsResponse_Response{Cmd: &tikvpb.BatchCommandsResponse_Response_Commit{Commit: &kvrpcpb.CommitResponse{ExecDetailsV2: &kvrpcpb.ExecDetailsV2{RuV2: &kvrpcpb.RUV2{}}}}}, false},
		{tikvpb.BatchCommandsResponse_Response{Cmd: &tikvpb.BatchCommandsResponse_Response_Coprocessor{Coprocessor: &coprocessor.Response{Data: []byte("cop")}}}, false},
		{tikvpb.BatchCommandsResponse_Response{Cmd: &tikvpb.BatchCommandsResponse_Response_CheckTxnStatus{CheckTxnStatus: &kvrpcpb.CheckTxnStatusResponse{LockTtl: 45}}}, false},
	} {
		t.Run(fmt.Sprintf("%T", tc.env.Cmd), func(t *testing.T) {
			raw, err := tc.env.Marshal()
			require.NoError(t, err)
			fast := decodeFlatHotResponse(raw)
			require.Equal(t, tc.hot, fast != nil)
			wire, err := (&tikvpb.BatchCommandsResponse{Responses: []*tikvpb.BatchCommandsResponse_Response{&tc.env}, RequestIds: []uint64{1}}).Marshal()
			require.NoError(t, err)
			var standard tikvpb.BatchCommandsResponse
			require.NoError(t, standard.Unmarshal(wire))
			want, err := tikvrpc.FromBatchCommandsResponse(standard.Responses[0])
			require.NoError(t, err)
			c := new(flatTCPConn)
			call := acquireFlatCall()
			call.reqID = 1
			c.registerCall(1, call)
			var batch flatResponseBatch
			require.NoError(t, batch.deliver(c, wire))
			got := <-call.resCh
			require.NoError(t, call.err)
			require.Equal(t, want, got)
			if fast != nil {
				require.Equal(t, want, fast)
			}
		})
	}
}

func flatTestExecDetails() *kvrpcpb.ExecDetailsV2 {
	return &kvrpcpb.ExecDetailsV2{TimeDetail: &kvrpcpb.TimeDetail{WaitWallTimeMs: 45}, TimeDetailV2: &kvrpcpb.TimeDetailV2{TotalRpcWallTimeNs: 10001}, WriteDetail: &kvrpcpb.WriteDetail{LatchWaitNanos: 88}, ScanDetailV2: &kvrpcpb.ScanDetailV2{TotalVersions: 3}}
}

type flatTestListener struct{ feedback *kvrpcpb.HealthFeedback }

func (l *flatTestListener) OnHealthFeedback(h *kvrpcpb.HealthFeedback) { l.feedback = h }

func TestFlatRPCBatchMetadata(t *testing.T) {
	l := new(flatTestListener)
	var listener ClientEventListener = l
	load := uint64(0)
	c := &flatTCPConn{tikvLoad: &load, eventListener: new(atomic.Pointer[ClientEventListener])}
	c.eventListener.Store(&listener)
	fb := &kvrpcpb.HealthFeedback{StoreId: 3, FeedbackSeqNo: 81}
	wire, err := (&tikvpb.BatchCommandsResponse{HealthFeedback: fb, TransportLayerLoad: 89, TikvSendTimeNs: 456}).Marshal()
	require.NoError(t, err)
	// The malformed inner payload belongs to a cancelled request with an unpacked ID.
	wire = append(wire, 0x0a, 1, 0xff, 0x10, 35)
	var b flatResponseBatch
	require.NoError(t, b.deliver(c, wire))
	require.Equal(t, fb, l.feedback)
	require.EqualValues(t, 89, load)
	for _, buf := range [][]byte{{0}, {0x0a, 1}, {0x10, 0x80}, {0x12, 1, 0xff}, {0x19, 0, 0, 0, 0, 0, 0, 0, 0}} {
		require.Error(t, b.deliver(c, buf))
	}
	call := acquireFlatCall()
	call.reqID = 35
	c.registerCall(35, call)
	require.Error(t, b.deliver(c, wire))
	require.Nil(t, <-call.resCh)
	require.Error(t, call.err)
}

func BenchmarkFlatRPCResponse(b *testing.B) {
	env := &tikvpb.BatchCommandsResponse_Response{Cmd: &tikvpb.BatchCommandsResponse_Response_Get{Get: &kvrpcpb.GetResponse{Value: []byte("row value"), ExecDetailsV2: flatTestExecDetails()}}}
	wire, err := env.Marshal()
	require.NoError(b, err)
	outer, err := (&tikvpb.BatchCommandsResponse{Responses: []*tikvpb.BatchCommandsResponse_Response{env}, RequestIds: []uint64{1}}).Marshal()
	require.NoError(b, err)
	b.Run("wire", func(b *testing.B) {
		for b.Loop() {
			if decodeFlatHotResponse(wire) == nil {
				b.Fatal("unexpected fallback")
			}
		}
	})
	b.Run("protobuf", func(b *testing.B) {
		for b.Loop() {
			var batch tikvpb.BatchCommandsResponse
			if err := batch.Unmarshal(outer); err != nil {
				b.Fatal(err)
			}
			if _, err := tikvrpc.FromBatchCommandsResponse(batch.Responses[0]); err != nil {
				b.Fatal(err)
			}
		}
	})
}
