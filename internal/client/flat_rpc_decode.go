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
	"errors"
	"sync/atomic"

	"github.com/pingcap/kvproto/pkg/kvrpcpb"
	"github.com/pingcap/kvproto/pkg/tikvpb"
	"github.com/tikv/client-go/v2/tikvrpc"
	"google.golang.org/protobuf/encoding/protowire"
)

var errInvalidFlatResponse = errors.New("flat_rpc: invalid protobuf response")

type flatField struct {
	number protowire.Number
	typ    protowire.Type
	value  uint64
	data   []byte
}

func nextFlatField(buf []byte) (flatField, []byte, bool) {
	num, typ, n := protowire.ConsumeTag(buf)
	if n < 0 || !num.IsValid() {
		return flatField{}, nil, false
	}
	buf = buf[n:]
	f := flatField{number: num, typ: typ}
	switch typ {
	case protowire.BytesType:
		f.data, n = protowire.ConsumeBytes(buf)
		f.data = f.data[:len(f.data):len(f.data)]
	case protowire.VarintType:
		f.value, n = protowire.ConsumeVarint(buf)
	default:
		n = protowire.ConsumeFieldValue(num, typ, buf)
	}
	if n < 0 {
		return f, nil, false
	}
	return f, buf[n:], true
}

type flatResponseBatch struct {
	payloads [][]byte
	ids      []uint64
}

func (b *flatResponseBatch) deliver(c *flatTCPConn, buf []byte) error {
	clear(b.payloads)
	b.payloads = b.payloads[:0]
	b.ids = b.ids[:0]
	var load uint64
	var feedback *kvrpcpb.HealthFeedback
	var listener *ClientEventListener
	if c.eventListener != nil {
		listener = c.eventListener.Load()
	}
	for len(buf) > 0 {
		f, rest, ok := nextFlatField(buf)
		if !ok {
			return errInvalidFlatResponse
		}
		buf = rest
		switch f.number {
		case 1:
			if f.typ != protowire.BytesType {
				return errInvalidFlatResponse
			}
			b.payloads = append(b.payloads, f.data)
		case 2:
			switch f.typ {
			case protowire.VarintType:
				b.ids = append(b.ids, f.value)
			case protowire.BytesType:
				for len(f.data) > 0 {
					v, n := protowire.ConsumeVarint(f.data)
					if n < 0 {
						return errInvalidFlatResponse
					}
					b.ids = append(b.ids, v)
					f.data = f.data[n:]
				}
			default:
				return errInvalidFlatResponse
			}
		case 3, 5:
			if f.typ != protowire.VarintType {
				return errInvalidFlatResponse
			}
			if f.number == 3 {
				load = f.value
			}
		case 4:
			if f.typ != protowire.BytesType {
				return errInvalidFlatResponse
			}
			if listener != nil && *listener != nil {
				if feedback == nil {
					feedback = new(kvrpcpb.HealthFeedback)
				}
				if err := feedback.Unmarshal(f.data); err != nil {
					return err
				}
			}
		}
	}
	if c.tikvLoad != nil {
		atomic.StoreUint64(c.tikvLoad, load)
	}
	if feedback != nil {
		(*listener).OnHealthFeedback(feedback)
	}
	for i, id := range b.ids[:min(len(b.ids), len(b.payloads))] {
		call := c.popCall(id)
		if call == nil {
			continue
		}
		raw := b.payloads[i]
		if resp := decodeFlatHotResponse(raw); resp != nil {
			call.completeResp(resp)
			continue
		}
		var env tikvpb.BatchCommandsResponse_Response
		if err := env.Unmarshal(raw); err != nil {
			call.completeErr(err)
			return err
		}
		call.completeEnvelope(&env)
	}
	return nil
}

func (c *flatCall) completeEnvelope(env *tikvpb.BatchCommandsResponse_Response) {
	r, err := tikvrpc.FromBatchCommandsResponse(env)
	if err != nil {
		c.completeErr(err)
		return
	}
	c.completeResp(r)
}

type flatExecDetailsCarrier struct {
	details kvrpcpb.ExecDetailsV2
	time    kvrpcpb.TimeDetail
	timeV2  kvrpcpb.TimeDetailV2
	scan    kvrpcpb.ScanDetailV2
	write   kvrpcpb.WriteDetail
}

func (d *flatExecDetailsCarrier) decode(buf []byte) bool {
	for len(buf) > 0 {
		f, rest, ok := nextFlatField(buf)
		if !ok || f.typ != protowire.BytesType {
			return false
		}
		buf = rest
		var msg interface{ Unmarshal([]byte) error }
		var last protowire.Number
		switch f.number {
		case 1:
			d.details.TimeDetail = &d.time
			msg = &d.time
			last = 4
		case 2:
			d.details.ScanDetailV2 = &d.scan
			msg = &d.scan
			last = 18
		case 3:
			d.details.WriteDetail = &d.write
			msg = &d.write
			last = 17
		case 4:
			d.details.TimeDetailV2 = &d.timeV2
			msg = &d.timeV2
			last = 7
		default:
			return false
		}
		// Each supported detail currently consists of consecutive uint64 fields.
		for data := f.data; len(data) > 0; {
			scalar, tail, ok := nextFlatField(data)
			if !ok || scalar.typ != protowire.VarintType || scalar.number > last {
				return false
			}
			data = tail
		}
		if msg.Unmarshal(f.data) != nil {
			return false
		}
	}
	return true
}

type flatHotResponse[T any] struct {
	response tikvrpc.Response
	message  T
	details  flatExecDetailsCarrier
}

func decodeFlatHotResponse(raw []byte) *tikvrpc.Response {
	f, rest, ok := nextFlatField(raw)
	if !ok || len(rest) != 0 || f.typ != protowire.BytesType {
		return nil
	}
	switch f.number {
	case 1:
		return decodeFlatGet(f.data)
	case 7:
		return decodeFlatBatchGet(f.data)
	case 3:
		return decodeFlatPrewrite(f.data)
	case 4:
		return decodeFlatCommit(f.data)
	case 23:
		return decodeFlatPessimisticLock(f.data)
	case 24:
		return decodeFlatPessimisticRollback(f.data)
	}
	return nil
}
func decodeFlatGet(buf []byte) *tikvrpc.Response {
	r := new(flatHotResponse[kvrpcpb.GetResponse])
	for len(buf) > 0 {
		f, rest, ok := nextFlatField(buf)
		if !ok {
			return nil
		}
		buf = rest
		switch f.number {
		case 6:
			if f.typ != protowire.BytesType || !r.details.decode(f.data) {
				return nil
			}
			r.message.ExecDetailsV2 = &r.details.details
		case 3:
			if f.typ != protowire.BytesType {
				return nil
			}
			r.message.Value = f.data
		case 4:
			if f.typ != protowire.VarintType {
				return nil
			}
			r.message.NotFound = f.value != 0
		case 7:
			if f.typ != protowire.VarintType {
				return nil
			}
			r.message.CommitTs = f.value
		default:
			return nil
		}
	}
	r.response.Resp = &r.message
	return &r.response
}
func decodeFlatBatchGet(buf []byte) *tikvrpc.Response {
	r := new(flatHotResponse[kvrpcpb.BatchGetResponse])

	var count int
	for data := buf; len(data) > 0; {
		f, rest, ok := nextFlatField(data)
		if !ok {
			return nil
		}
		if f.number == 2 {
			count++
		}
		data = rest
	}
	var pairs []kvrpcpb.KvPair
	if count > 0 {
		pairs = make([]kvrpcpb.KvPair, count)
		r.message.Pairs = make([]*kvrpcpb.KvPair, 0, count)
	}
	for len(buf) > 0 {
		f, rest, ok := nextFlatField(buf)
		if !ok {
			return nil
		}
		buf = rest
		switch f.number {
		case 4:
			if f.typ != protowire.BytesType || !r.details.decode(f.data) {
				return nil
			}
			r.message.ExecDetailsV2 = &r.details.details
		case 2:
			if f.typ != protowire.BytesType {
				return nil
			}
			pair := &pairs[len(r.message.Pairs)]
			if !decodeFlatPair(pair, f.data) {
				return nil
			}
			r.message.Pairs = append(r.message.Pairs, pair)
		default:
			return nil
		}
	}
	r.response.Resp = &r.message
	return &r.response
}
func decodeFlatPrewrite(buf []byte) *tikvrpc.Response {
	r := new(flatHotResponse[kvrpcpb.PrewriteResponse])
	for len(buf) > 0 {
		f, rest, ok := nextFlatField(buf)
		if !ok {
			return nil
		}
		buf = rest
		switch f.number {
		case 5:
			if f.typ != protowire.BytesType || !r.details.decode(f.data) {
				return nil
			}
			r.message.ExecDetailsV2 = &r.details.details
		case 3:
			if f.typ != protowire.VarintType {
				return nil
			}
			r.message.MinCommitTs = f.value
		case 4:
			if f.typ != protowire.VarintType {
				return nil
			}
			r.message.OnePcCommitTs = f.value
		default:
			return nil
		}
	}
	r.response.Resp = &r.message
	return &r.response
}
func decodeFlatCommit(buf []byte) *tikvrpc.Response {
	r := new(flatHotResponse[kvrpcpb.CommitResponse])
	for len(buf) > 0 {
		f, rest, ok := nextFlatField(buf)
		if !ok {
			return nil
		}
		buf = rest
		switch f.number {
		case 4:
			if f.typ != protowire.BytesType || !r.details.decode(f.data) {
				return nil
			}
			r.message.ExecDetailsV2 = &r.details.details
		case 3:
			if f.typ != protowire.VarintType {
				return nil
			}
			r.message.CommitVersion = f.value
		default:
			return nil
		}
	}
	r.response.Resp = &r.message
	return &r.response
}
func decodeFlatPessimisticLock(buf []byte) *tikvrpc.Response {
	r := new(flatHotResponse[kvrpcpb.PessimisticLockResponse])
	for len(buf) > 0 {
		f, rest, ok := nextFlatField(buf)
		if !ok {
			return nil
		}
		buf = rest
		switch f.number {
		case 7:
			if f.typ != protowire.BytesType || !r.details.decode(f.data) {
				return nil
			}
			r.message.ExecDetailsV2 = &r.details.details
		case 3:
			if f.typ != protowire.VarintType {
				return nil
			}
			r.message.CommitTs = f.value
		case 4:
			if f.typ != protowire.BytesType {
				return nil
			}
			r.message.Value = f.data
		case 5:
			if f.typ != protowire.BytesType {
				return nil
			}
			r.message.Values = append(r.message.Values, f.data)
		case 6:
			switch f.typ {
			case protowire.VarintType:
				r.message.NotFounds = append(r.message.NotFounds, f.value != 0)
			case protowire.BytesType:
				for len(f.data) > 0 {
					v, n := protowire.ConsumeVarint(f.data)
					if n < 0 {
						return nil
					}
					r.message.NotFounds = append(r.message.NotFounds, v != 0)
					f.data = f.data[n:]
				}
			default:
				return nil
			}
		default:
			return nil
		}
	}
	r.response.Resp = &r.message
	return &r.response
}
func decodeFlatPessimisticRollback(buf []byte) *tikvrpc.Response {
	r := new(flatHotResponse[kvrpcpb.PessimisticRollbackResponse])
	for len(buf) > 0 {
		f, rest, ok := nextFlatField(buf)
		if !ok {
			return nil
		}
		buf = rest
		switch f.number {
		case 3:
			if f.typ != protowire.BytesType || !r.details.decode(f.data) {
				return nil
			}
			r.message.ExecDetailsV2 = &r.details.details
		default:
			return nil
		}
	}
	r.response.Resp = &r.message
	return &r.response
}

func decodeFlatPair(pair *kvrpcpb.KvPair, buf []byte) bool {
	for len(buf) > 0 {
		f, rest, ok := nextFlatField(buf)
		if !ok {
			return false
		}
		buf = rest
		switch {
		case f.number == 2 && f.typ == protowire.BytesType:
			pair.Key = f.data
		case f.number == 3 && f.typ == protowire.BytesType:
			pair.Value = f.data
		case f.number == 4 && f.typ == protowire.VarintType:
			pair.CommitTs = f.value
		default:
			return false
		}
	}
	return true
}
