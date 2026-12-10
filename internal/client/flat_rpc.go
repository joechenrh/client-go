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
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"io"
	"math/bits"
	"net"
	"os"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pingcap/kvproto/pkg/tikvpb"
	"github.com/pkg/errors"
	"github.com/tikv/client-go/v2/config"
	"github.com/tikv/client-go/v2/tikvrpc"
	"github.com/tikv/client-go/v2/util/async"
)

const (
	flatRPCMagic       = "FLATRPC1"
	flatSlotMask       = 65535
	flatSlotTableSize  = flatSlotMask + 1
	flatMaxFrameSize   = 64 * 1024 * 1024
	flatCoarseTickDur  = 100 * time.Millisecond
	flatFastTimeoutMin = 500 * time.Millisecond
)

var (
	clientArchOptFlag              atomic.Bool
	clientFlatRPCFlag              atomic.Bool
	clientFlatRPCZeroUnmarshalFlag atomic.Bool
	flatRPCPortOffset              = 1000
)

// TiDB and standalone FlatRPC clients share the I/O ablation switch.
var flatIOBatch = true

func init() {
	switch os.Getenv("TIDB_ARCH_IO_BATCH") {
	case "0", "false", "off", "OFF":
		flatIOBatch = false
	}
	flat := os.Getenv("CLIENT_GO_FLAT_RPC") == "1"
	arch, configured := os.LookupEnv("CLIENT_GO_ARCH_OPT")
	clientFlatRPCFlag.Store(flat)
	clientFlatRPCZeroUnmarshalFlag.Store(os.Getenv("CLIENT_GO_FLAT_RPC_ZERO_UNMARSHAL") != "0")
	clientArchOptFlag.Store(flat || !configured || arch == "1")
	if s := os.Getenv("CLIENT_GO_FLAT_RPC_PORT_OFFSET"); s != "" {
		if v, err := strconv.Atoi(s); err == nil && v > 0 && v < 65535 {
			flatRPCPortOffset = v
		}
	}
}

// ClientArchOptEnabled reports whether client-go architectural hot-path optimizations are enabled.
func ClientArchOptEnabled() bool {
	return clientArchOptFlag.Load()
}

// FlatRPCEnabled reports whether the FlatRPC binary TCP batch transport is enabled.
func FlatRPCEnabled() bool {
	return clientFlatRPCFlag.Load()
}

type sizedProtoMarshaler interface {
	Size() int
	MarshalToSizedBuffer(dAtA []byte) (int, error)
}

// flatCmdWireTag returns the exact protobuf wire tag bytes of BatchCommandsRequest_Request's oneof cmd field.
func flatCmdWireTag(tp tikvrpc.CmdType) (b0 byte, b1 byte, tagLen int, ok bool) {
	switch tp {
	case tikvrpc.CmdGet:
		return 0x0a, 0, 1, true
	case tikvrpc.CmdScan:
		return 0x12, 0, 1, true
	case tikvrpc.CmdPrewrite:
		return 0x1a, 0, 1, true
	case tikvrpc.CmdCommit:
		return 0x22, 0, 1, true
	case tikvrpc.CmdCleanup:
		return 0x32, 0, 1, true
	case tikvrpc.CmdBatchGet:
		return 0x3a, 0, 1, true
	case tikvrpc.CmdBatchRollback:
		return 0x42, 0, 1, true
	case tikvrpc.CmdScanLock:
		return 0x4a, 0, 1, true
	case tikvrpc.CmdResolveLock:
		return 0x52, 0, 1, true
	case tikvrpc.CmdGC:
		return 0x5a, 0, 1, true
	case tikvrpc.CmdDeleteRange:
		return 0x62, 0, 1, true
	case tikvrpc.CmdRawGet:
		return 0x6a, 0, 1, true
	case tikvrpc.CmdRawBatchGet:
		return 0x72, 0, 1, true
	case tikvrpc.CmdRawPut:
		return 0x7a, 0, 1, true
	case tikvrpc.CmdRawBatchPut:
		return 0x82, 0x01, 2, true
	case tikvrpc.CmdRawDelete:
		return 0x8a, 0x01, 2, true
	case tikvrpc.CmdRawBatchDelete:
		return 0x92, 0x01, 2, true
	case tikvrpc.CmdRawScan:
		return 0x9a, 0x01, 2, true
	case tikvrpc.CmdRawDeleteRange:
		return 0xa2, 0x01, 2, true
	case tikvrpc.CmdCop:
		return 0xb2, 0x01, 2, true
	case tikvrpc.CmdPessimisticLock:
		return 0xba, 0x01, 2, true
	case tikvrpc.CmdPessimisticRollback:
		return 0xc2, 0x01, 2, true
	case tikvrpc.CmdCheckTxnStatus:
		return 0xca, 0x01, 2, true
	case tikvrpc.CmdTxnHeartBeat:
		return 0xd2, 0x01, 2, true
	case tikvrpc.CmdCheckSecondaryLocks:
		return 0x8a, 0x02, 2, true
	case tikvrpc.CmdFlashbackToVersion:
		return 0x9a, 0x02, 2, true
	case tikvrpc.CmdPrepareFlashbackToVersion:
		return 0xa2, 0x02, 2, true
	case tikvrpc.CmdFlush:
		return 0xaa, 0x02, 2, true
	case tikvrpc.CmdBufferBatchGet:
		return 0xb2, 0x02, 2, true
	case tikvrpc.CmdGetHealthFeedback:
		return 0xba, 0x02, 2, true
	case tikvrpc.CmdBroadcastTxnStatus:
		return 0xc2, 0x02, 2, true
	case tikvrpc.CmdEmpty:
		return 0xfa, 0x0f, 2, true
	default:
		return 0, 0, 0, false
	}
}

func uvarintSize(x uint64) int {
	return (bits.Len64(x|1) + 6) / 7
}

func putUvarint(dst []byte, x uint64) int {
	i := 0
	for x >= 0x80 {
		dst[i] = byte(x) | 0x80
		x >>= 7
		i++
	}
	dst[i] = byte(x)
	return i + 1
}

// encodeFlatRequestEntry marshals a single tikvrpc.Request directly as a field-1 entry
// (`0x0a <len> <oneof_tag> <cmd_len> <cmd_bytes>`) of tikvpb.BatchCommandsRequest into a pooled buffer,
// avoiding ToBatchCommandsRequest() and encodedBatchCmd heap allocations.
func encodeFlatRequestEntry(req *tikvrpc.Request) (bufPtr *[]byte, n int, ok bool, err error) {
	if req == nil || req.Req == nil {
		return nil, 0, false, nil
	}
	b0, b1, tagLen, supported := flatCmdWireTag(req.Type)
	if !supported {
		return nil, 0, false, nil
	}
	msg, isMarshaler := req.Req.(sizedProtoMarshaler)
	if !isMarshaler {
		return nil, 0, false, nil
	}
	innerSize := msg.Size()
	innerLenSize := uvarintSize(uint64(innerSize))
	reqEntrySize := tagLen + innerLenSize + innerSize
	outerLenSize := uvarintSize(uint64(reqEntrySize))
	totalSize := 1 + outerLenSize + reqEntrySize

	bufPtr = globalEncodedMsgDataPool.Get(totalSize)
	dst := (*bufPtr)[:totalSize]
	pos := 0
	dst[pos] = 0x0a
	pos++
	pos += putUvarint(dst[pos:], uint64(reqEntrySize))
	dst[pos] = b0
	pos++
	if tagLen == 2 {
		dst[pos] = b1
		pos++
	}
	pos += putUvarint(dst[pos:], uint64(innerSize))
	written, err := msg.MarshalToSizedBuffer(dst[pos:totalSize])
	if err != nil {
		globalEncodedMsgDataPool.Put(bufPtr)
		return nil, 0, true, errors.WithStack(err)
	}
	if written != innerSize {
		globalEncodedMsgDataPool.Put(bufPtr)
		return nil, 0, true, errors.Errorf("flat_rpc marshaled size mismatch: got %d, want %d", written, innerSize)
	}
	return bufPtr, totalSize, true, nil
}

// appendFlatBatchFooter appends field 2 (`request_ids` packed) and field 3 (`client_send_time_ns`)
// of tikvpb.BatchCommandsRequest to dst.
func appendFlatBatchFooter(dst []byte, reqIDs []uint64, sendTimeNs uint64) []byte {
	if len(reqIDs) > 0 {
		var idsBytesLen int
		for _, id := range reqIDs {
			idsBytesLen += uvarintSize(id)
		}
		var hdr [11]byte
		hdr[0] = 0x12
		hn := 1 + putUvarint(hdr[1:], uint64(idsBytesLen))
		dst = append(dst, hdr[:hn]...)
		for _, id := range reqIDs {
			n := putUvarint(hdr[:], id)
			dst = append(dst, hdr[:n]...)
		}
	}
	if sendTimeNs != 0 {
		var tsBuf [11]byte
		tsBuf[0] = 0x18
		n := 1 + putUvarint(tsBuf[1:], sendTimeNs)
		dst = append(dst, tsBuf[:n]...)
	}
	return dst
}

type flatCall struct {
	reqID      uint64
	wireBuf    *[]byte
	wireLen    int
	deadlineNs int64
	resCh      chan *tikvrpc.Response
	cb         async.Callback[*tikvrpc.Response]
	postAsync  func(*tikvrpc.Response, error)
	err        error
	done       atomic.Bool
}

var flatCallPool = sync.Pool{
	New: func() any {
		return &flatCall{
			resCh: make(chan *tikvrpc.Response, 1),
		}
	},
}

func acquireFlatCall() *flatCall {
	c := flatCallPool.Get().(*flatCall)
	c.reqID = 0
	c.wireBuf = nil
	c.wireLen = 0
	c.deadlineNs = 0
	c.cb = nil
	c.postAsync = nil
	c.err = nil
	c.done.Store(false)
	return c
}

func releaseFlatCall(c *flatCall) {
	c.wireBuf = nil
	c.cb = nil
	c.postAsync = nil
	c.err = nil
	flatCallPool.Put(c)
}

func (c *flatCall) completeResp(resp *tikvrpc.Response) {
	if !c.done.CompareAndSwap(false, true) {
		return
	}
	if c.postAsync != nil {
		c.postAsync(resp, nil)
		return
	}
	c.resCh <- resp
}

func (c *flatCall) completeErr(err error) {
	if !c.done.CompareAndSwap(false, true) {
		return
	}
	if c.postAsync != nil {
		c.postAsync(nil, err)
		return
	}
	c.err = err
	c.resCh <- nil
}

type flatTCPConn struct {
	flatAddr      string
	dialTimeout   time.Duration
	maxBatchSize  int
	sendCh        chan *flatCall
	closed        chan struct{}
	closeOnce     sync.Once
	idAlloc       atomic.Uint64
	slots         [flatSlotTableSize]atomic.Pointer[flatCall]
	overflowMu    sync.Mutex
	overflow      map[uint64]*flatCall
	tikvLoad      *uint64
	eventListener *atomic.Pointer[ClientEventListener]

	connMu  sync.Mutex
	tcpConn *net.TCPConn
}

type flatRPCPool struct {
	conns []*flatTCPConn
	rr    atomic.Uint32
}

func deriveFlatRPCAddr(grpcAddr string) (string, bool) {
	host, portStr, err := net.SplitHostPort(grpcAddr)
	if err != nil {
		return "", false
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port <= 0 || port+flatRPCPortOffset > 65535 {
		return "", false
	}
	return net.JoinHostPort(host, strconv.Itoa(port+flatRPCPortOffset)), true
}

func dialFlatTCP(flatAddr string, dialTimeout time.Duration) (*net.TCPConn, error) {
	conn, err := net.DialTimeout("tcp", flatAddr, dialTimeout)
	if err != nil {
		return nil, err
	}
	tcpConn, ok := conn.(*net.TCPConn)
	if !ok {
		_ = conn.Close()
		return nil, errors.New("flat_rpc: not a TCPConn")
	}
	_ = tcpConn.SetNoDelay(true)
	bufferSize := 256 * 1024
	if flatIOBatch {
		bufferSize = 512 * 1024
	}
	_ = tcpConn.SetReadBuffer(bufferSize)
	_ = tcpConn.SetWriteBuffer(bufferSize)
	_ = tcpConn.SetDeadline(time.Now().Add(dialTimeout))
	if _, err := tcpConn.Write([]byte(flatRPCMagic)); err != nil {
		_ = tcpConn.Close()
		return nil, err
	}
	var reply [8]byte
	if _, err := io.ReadFull(tcpConn, reply[:]); err != nil {
		_ = tcpConn.Close()
		return nil, err
	}
	if !bytes.Equal(reply[:], []byte(flatRPCMagic)) {
		_ = tcpConn.Close()
		return nil, errors.New("flat_rpc: invalid handshake magic")
	}
	_ = tcpConn.SetDeadline(time.Time{})
	return tcpConn, nil
}

func tryNewFlatRPCPool(
	grpcAddr string,
	connCount uint,
	cfg config.TiKVClient,
	dialTimeout time.Duration,
	tikvLoad *uint64,
	eventListener *atomic.Pointer[ClientEventListener],
) *flatRPCPool {
	flatAddr, ok := deriveFlatRPCAddr(grpcAddr)
	if !ok {
		return nil
	}
	if connCount == 0 {
		connCount = 1
	}
	maxBatch := int(cfg.MaxBatchSize)
	if maxBatch <= 0 {
		maxBatch = 128
	}
	firstConn, err := dialFlatTCP(flatAddr, 500*time.Millisecond)
	if err != nil {
		return nil
	}
	conns := make([]*flatTCPConn, 0, connCount)
	for i := uint(0); i < connCount; i++ {
		var tc *net.TCPConn
		if i == 0 {
			tc = firstConn
		} else {
			tc, err = dialFlatTCP(flatAddr, dialTimeout)
			if err != nil {
				for _, prev := range conns {
					prev.Close()
				}
				return nil
			}
		}
		fc := &flatTCPConn{
			flatAddr:      flatAddr,
			dialTimeout:   dialTimeout,
			maxBatchSize:  maxBatch,
			sendCh:        make(chan *flatCall, 4096),
			closed:        make(chan struct{}),
			overflow:      make(map[uint64]*flatCall),
			tikvLoad:      tikvLoad,
			eventListener: eventListener,
			tcpConn:       tc,
		}
		fc.start(tc)
		conns = append(conns, fc)
	}
	return &flatRPCPool{conns: conns}
}

func (p *flatRPCPool) pick() *flatTCPConn {
	if len(p.conns) == 1 {
		return p.conns[0]
	}
	idx := p.rr.Add(1) % uint32(len(p.conns))
	return p.conns[idx]
}

func (p *flatRPCPool) Close() {
	for _, c := range p.conns {
		c.Close()
	}
}

func (c *flatTCPConn) start(initial *net.TCPConn) {
	go c.sendLoop()
	go c.recvLoop(initial)
	go c.timeoutSweepLoop()
}

func (c *flatTCPConn) Close() {
	c.closeOnce.Do(func() {
		close(c.closed)
		c.connMu.Lock()
		tc := c.tcpConn
		c.tcpConn = nil
		c.connMu.Unlock()
		if tc != nil {
			_ = tc.Close()
		}
		c.failAllInFlight(errors.New("batchConn closed"))
	})
}

func (c *flatTCPConn) registerCall(id uint64, call *flatCall) {
	slot := &c.slots[id&flatSlotMask]
	if slot.CompareAndSwap(nil, call) {
		return
	}
	c.overflowMu.Lock()
	c.overflow[id] = call
	c.overflowMu.Unlock()
}

func (c *flatTCPConn) popCall(id uint64) *flatCall {
	slot := &c.slots[id&flatSlotMask]
	if cur := slot.Load(); cur != nil && cur.reqID == id {
		if slot.CompareAndSwap(cur, nil) {
			return cur
		}
	}
	c.overflowMu.Lock()
	call, ok := c.overflow[id]
	if ok {
		delete(c.overflow, id)
	}
	c.overflowMu.Unlock()
	return call
}

func (c *flatTCPConn) removeCall(call *flatCall) {
	id := call.reqID
	if id == 0 {
		return
	}
	slot := &c.slots[id&flatSlotMask]
	if slot.CompareAndSwap(call, nil) {
		return
	}
	c.overflowMu.Lock()
	if cur, ok := c.overflow[id]; ok && cur == call {
		delete(c.overflow, id)
	}
	c.overflowMu.Unlock()
}

func (c *flatTCPConn) failAllInFlight(err error) {
	for i := range c.slots {
		if call := c.slots[i].Swap(nil); call != nil {
			call.completeErr(err)
		}
	}
	c.overflowMu.Lock()
	for id, call := range c.overflow {
		delete(c.overflow, id)
		call.completeErr(err)
	}
	c.overflowMu.Unlock()
}

func (c *flatTCPConn) timeoutSweepLoop() {
	ticker := time.NewTicker(flatCoarseTickDur)
	defer ticker.Stop()
	for {
		select {
		case <-c.closed:
			return
		case now := <-ticker.C:
			nowNs := now.UnixNano()
			for i := range c.slots {
				call := c.slots[i].Load()
				if call != nil && call.deadlineNs > 0 && nowNs > call.deadlineNs {
					if c.slots[i].CompareAndSwap(call, nil) {
						call.completeErr(errors.WithMessage(context.DeadlineExceeded, "flat_rpc wait recvLoop timeout"))
					}
				}
			}
			c.overflowMu.Lock()
			for id, call := range c.overflow {
				if call.deadlineNs > 0 && nowNs > call.deadlineNs {
					delete(c.overflow, id)
					call.completeErr(errors.WithMessage(context.DeadlineExceeded, "flat_rpc wait recvLoop timeout"))
				}
			}
			c.overflowMu.Unlock()
		}
	}
}

func (c *flatTCPConn) getOrReconnect() (*net.TCPConn, error) {
	c.connMu.Lock()
	defer c.connMu.Unlock()
	select {
	case <-c.closed:
		return nil, errors.New("batchConn closed")
	default:
	}
	if c.tcpConn != nil {
		return c.tcpConn, nil
	}
	tc, err := dialFlatTCP(c.flatAddr, c.dialTimeout)
	if err != nil {
		return nil, err
	}
	c.tcpConn = tc
	go c.recvLoop(tc)
	return tc, nil
}

func (c *flatTCPConn) dropConn(tc *net.TCPConn, err error) {
	c.connMu.Lock()
	if c.tcpConn == tc {
		c.tcpConn = nil
		_ = tc.Close()
	}
	c.connMu.Unlock()
	c.failAllInFlight(err)
}

func (c *flatTCPConn) sendLoop() {
	maxBatch := c.maxBatchSize
	if flatIOBatch {
		maxBatch = max(maxBatch, 256)
	}
	batch := make([]*flatCall, 0, maxBatch)
	reqIDs := make([]uint64, 0, maxBatch)
	writeBuf := make([]byte, 0, 128*1024)

	releaseWire := func(call *flatCall) {
		if call.wireBuf != nil {
			globalEncodedMsgDataPool.Put(call.wireBuf)
			call.wireBuf = nil
		}
	}

	var pending *flatCall
	for {
		first := pending
		pending = nil
		if first == nil {
			select {
			case <-c.closed:
				return
			case first = <-c.sendCh:
			}
		}

		batch = append(batch[:0], first)
		batchBytes := first.wireLen
	drainLoop:
		for len(batch) < maxBatch {
			var next *flatCall
			select {
			case next = <-c.sendCh:
			default:
				if flatIOBatch || len(batch) > 1 {
					break drainLoop
				}
				runtime.Gosched()
				select {
				case next = <-c.sendCh:
				default:
					break drainLoop
				}
			}
			// Reserve space for packed request IDs, the timestamp and the frame header.
			const maxFrameOverhead = 4 + 1 + binary.MaxVarintLen32 + 1 + binary.MaxVarintLen64
			if flatIOBatch && batchBytes+next.wireLen+(len(batch)+1)*binary.MaxVarintLen64+maxFrameOverhead > 256*1024 {
				pending = next
				break
			}
			batch = append(batch, next)
			batchBytes += next.wireLen
		}

		tc, connErr := c.getOrReconnect()
		if connErr != nil {
			for i, call := range batch {
				releaseWire(call)
				call.completeErr(connErr)
				batch[i] = nil
			}
			continue
		}

		writeBuf = writeBuf[:4] // 4-byte little-endian frame length placeholder
		reqIDs = reqIDs[:0]
		for i, call := range batch {
			if call.done.Load() {
				releaseWire(call)
				batch[i] = nil
				continue
			}
			id := c.idAlloc.Add(1)
			call.reqID = id
			c.registerCall(id, call)
			reqIDs = append(reqIDs, id)
			writeBuf = append(writeBuf, (*call.wireBuf)[:call.wireLen]...)
			releaseWire(call)
			batch[i] = nil
		}

		if len(reqIDs) == 0 {
			continue
		}

		writeBuf = appendFlatBatchFooter(writeBuf, reqIDs, uint64(time.Now().UnixNano()))
		payloadLen := len(writeBuf) - 4
		binary.LittleEndian.PutUint32(writeBuf[:4], uint32(payloadLen))

		if _, err := tc.Write(writeBuf); err != nil {
			c.dropConn(tc, err)
		}
		if cap(writeBuf) > 2*1024*1024 {
			writeBuf = make([]byte, 0, 128*1024)
		}
	}
}

func (c *flatTCPConn) recvLoop(tc *net.TCPConn) {
	const (
		recvSlabSize      = 256 * 1024
		recvSlabMaxInline = 64 * 1024
	)
	readerSize := 128 * 1024
	if flatIOBatch {
		readerSize = 256 * 1024
	}
	reader := bufio.NewReaderSize(tc, readerSize)
	var slab []byte
	var lenBuf [4]byte
	var batch flatResponseBatch

	for {
		if _, err := io.ReadFull(reader, lenBuf[:]); err != nil {
			c.dropConn(tc, err)
			return
		}
		frameLen := int(binary.LittleEndian.Uint32(lenBuf[:]))
		if frameLen <= 0 || frameLen > flatMaxFrameSize {
			c.dropConn(tc, errors.Errorf("flat_rpc invalid response frame size %d", frameLen))
			return
		}
		// kvproto/tipb use gogo sharedBytes: unmarshaled response fields borrow slices
		// of the input buffer after Unmarshal returns, so each frame slice must remain immutable.
		var frameBuf []byte
		if frameLen <= recvSlabMaxInline {
			if len(slab) < frameLen {
				slab = make([]byte, recvSlabSize)
			}
			frameBuf = slab[:frameLen:frameLen]
			slab = slab[frameLen:]
		} else {
			frameBuf = make([]byte, frameLen)
		}
		if _, err := io.ReadFull(reader, frameBuf); err != nil {
			c.dropConn(tc, err)
			return
		}
		if clientFlatRPCZeroUnmarshalFlag.Load() {
			if err := batch.deliver(c, frameBuf); err != nil {
				c.dropConn(tc, err)
				return
			}
			continue
		}
		var batchResp tikvpb.BatchCommandsResponse
		if err := batchResp.Unmarshal(frameBuf); err != nil {
			c.dropConn(tc, err)
			return
		}

		if c.tikvLoad != nil {
			atomic.StoreUint64(c.tikvLoad, batchResp.GetTransportLayerLoad())
		}
		if hf := batchResp.GetHealthFeedback(); hf != nil && c.eventListener != nil {
			if listener := c.eventListener.Load(); listener != nil && *listener != nil {
				(*listener).OnHealthFeedback(hf)
			}
		}

		ids := batchResp.GetRequestIds()
		resps := batchResp.GetResponses()
		n := min(len(ids), len(resps))
		for i := 0; i < n; i++ {
			if call := c.popCall(ids[i]); call != nil {
				call.completeEnvelope(resps[i])
			}
		}
	}
}

func (p *flatRPCPool) sendSync(
	ctx context.Context,
	req *tikvrpc.Request,
	timeout time.Duration,
) (*tikvrpc.Response, bool, error) {
	wireBuf, wireLen, supported, err := encodeFlatRequestEntry(req)
	if !supported {
		return nil, false, nil
	}
	if err != nil {
		return nil, true, err
	}

	fc := p.pick()
	call := acquireFlatCall()
	call.wireBuf = wireBuf
	call.wireLen = wireLen
	if timeout >= flatFastTimeoutMin {
		call.deadlineNs = time.Now().Add(timeout).UnixNano()
	}

	var fastTimer *time.Timer
	var timeoutCh <-chan time.Time
	if timeout > 0 && timeout < flatFastTimeoutMin {
		fastTimer = time.NewTimer(timeout)
		timeoutCh = fastTimer.C
		defer fastTimer.Stop()
	}

	doneCh := ctx.Done()
	select {
	case fc.sendCh <- call:
	case <-doneCh:
		globalEncodedMsgDataPool.Put(wireBuf)
		call.done.Store(true)
		return nil, true, errors.WithStack(ctx.Err())
	case <-fc.closed:
		globalEncodedMsgDataPool.Put(wireBuf)
		call.done.Store(true)
		return nil, true, errors.New("batchConn closed")
	case <-timeoutCh:
		globalEncodedMsgDataPool.Put(wireBuf)
		call.done.Store(true)
		return nil, true, errors.WithMessage(context.DeadlineExceeded, "flat_rpc wait sendLoop")
	}

	if doneCh == nil && timeoutCh == nil {
		res := <-call.resCh
		if res == nil {
			err := call.err
			return nil, true, errors.WithStack(err)
		}
		releaseFlatCall(call)
		return res, true, nil
	}

	select {
	case res := <-call.resCh:
		if res == nil {
			err := call.err
			return nil, true, errors.WithStack(err)
		}
		releaseFlatCall(call)
		return res, true, nil
	case <-doneCh:
		call.done.Store(true)
		fc.removeCall(call)
		return nil, true, errors.WithStack(ctx.Err())
	case <-fc.closed:
		call.done.Store(true)
		fc.removeCall(call)
		return nil, true, errors.New("batchConn closed")
	case <-timeoutCh:
		call.done.Store(true)
		fc.removeCall(call)
		return nil, true, errors.WithMessage(context.DeadlineExceeded, "flat_rpc wait recvLoop timeout")
	}
}

func (p *flatRPCPool) sendAsync(
	ctx context.Context,
	req *tikvrpc.Request,
	post func(*tikvrpc.Response, error),
) bool {
	wireBuf, wireLen, supported, err := encodeFlatRequestEntry(req)
	if !supported {
		return false
	}
	if err != nil {
		post(nil, err)
		return true
	}

	fc := p.pick()
	call := acquireFlatCall()
	call.wireBuf = wireBuf
	call.wireLen = wireLen
	call.deadlineNs = time.Now().Add(ReadTimeoutMedium).UnixNano()

	var stopCancel func() bool
	call.postAsync = func(resp *tikvrpc.Response, err error) {
		if stopCancel != nil {
			stopCancel()
		}
		post(resp, err)
	}
	if ctx.Done() != nil {
		stopCancel = context.AfterFunc(ctx, func() {
			fc.removeCall(call)
			call.completeErr(ctx.Err())
		})
	}

	select {
	case fc.sendCh <- call:
	case <-ctx.Done():
		globalEncodedMsgDataPool.Put(wireBuf)
		call.completeErr(ctx.Err())
	case <-fc.closed:
		globalEncodedMsgDataPool.Put(wireBuf)
		if stopCancel != nil {
			stopCancel()
		}
		call.completeErr(errors.New("batchConn closed"))
	}
	return true
}
