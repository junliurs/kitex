/*
 * Copyright 2024 CloudWeGo Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package thrift

import (
	"fmt"
	"os"
	"reflect"
	"sync"
	"sync/atomic"

	"github.com/cloudwego/gopkg/bufiox"
	"github.com/cloudwego/gopkg/protocol/thrift"

	"github.com/cloudwego/kitex/internal/utils/safemcache"
	"github.com/cloudwego/kitex/pkg/remote"
	"github.com/cloudwego/kitex/pkg/remote/codec/perrors"
)

// ThriftMsgFastCodec ...
// Deprecated: use `github.com/cloudwego/gopkg/protocol/thrift.FastCodec`
type ThriftMsgFastCodec = thrift.FastCodec

func fastCodecAvailable(data interface{}) bool {
	_, ok := data.(thrift.FastCodec)
	return ok
}

// fastMarshalEstimateEnabled controls the estimated-size fast path. It is off
// by default: on 1 KiB payloads the scratch copy costs more than the exact
// BLength walk it replaces. Enable with KITEX_FAST_MARSHAL_ESTIMATE=1 for
// payloads large enough to amortize it.
var (
	fastMarshalEstimateOnce    sync.Once
	fastMarshalEstimateEnabled bool
	fastMarshalDirectOnce      sync.Once
	fastMarshalDirectEnabled   bool
	// fastMarshalHints maps the concrete message type to the last observed
	// payload length (without the message begin). It is only a hint: an
	// underestimate triggers a retry with a larger buffer, never a short write.
	fastMarshalHints sync.Map // reflect.Type -> *int64
	// counters for tests and diagnostics
	fastMarshalHits      int64
	fastMarshalFallbacks int64
	fastMarshalRetries   int64
)

const (
	fastMarshalHintSlackDiv = 8
	fastMarshalHintSlackMin = 512
	fastMarshalMaxHint      = 64 << 20
	fastMarshalMaxAttempts  = 3

	// The direct path commits the actual written length with MallocAck, so its
	// reservation only needs a small growth margin. A larger slack would be
	// discarded but still counted as output-buffer allocation.
	fastMarshalDirectSlackDiv = 64
	fastMarshalDirectSlackMin = 256
)

func fastMarshalEstimateOn() bool {
	fastMarshalEstimateOnce.Do(func() {
		switch os.Getenv("KITEX_FAST_MARSHAL_ESTIMATE") {
		case "1", "true", "on":
			fastMarshalEstimateEnabled = true
		default:
			fastMarshalEstimateEnabled = false
		}
	})
	return fastMarshalEstimateEnabled
}

func fastMarshalDirectOn() bool {
	fastMarshalDirectOnce.Do(func() {
		switch os.Getenv("KITEX_FAST_MARSHAL_DIRECT") {
		case "1", "true", "on":
			fastMarshalDirectEnabled = true
		default:
			fastMarshalDirectEnabled = false
		}
	})
	return fastMarshalDirectEnabled
}

func fastMarshalHint(key reflect.Type) (int, bool) {
	if v, ok := fastMarshalHints.Load(key); ok {
		return int(atomic.LoadInt64(v.(*int64))), true
	}
	return 0, false
}

func storeFastMarshalHint(key reflect.Type, payloadLen int) {
	if payloadLen <= 0 || payloadLen > fastMarshalMaxHint {
		return
	}
	v, _ := fastMarshalHints.LoadOrStore(key, new(int64))
	atomic.StoreInt64(v.(*int64), int64(payloadLen))
}

const (
	fastMarshalScratchRetain = 1 << 20
	fastMarshalScratchKeep   = 64
)

// fastMarshalScratchPool keeps encode scratch buffers across GC cycles. A
// sync.Pool would drop them on every GC, and this service allocates fast
// enough that the resulting 75 KB re-allocations would erase the win.
var fastMarshalScratchPool struct {
	mu   sync.Mutex
	bufs [][]byte
}

func getFastMarshalScratch(size int) []byte {
	p := &fastMarshalScratchPool
	p.mu.Lock()
	if n := len(p.bufs); n > 0 {
		buf := p.bufs[n-1]
		p.bufs = p.bufs[:n-1]
		p.mu.Unlock()
		if cap(buf) >= size {
			return buf[:size]
		}
		return make([]byte, size)
	}
	p.mu.Unlock()
	return make([]byte, size)
}

func putFastMarshalScratch(scratch []byte) {
	if cap(scratch) > fastMarshalScratchRetain {
		return
	}
	p := &fastMarshalScratchPool
	p.mu.Lock()
	if len(p.bufs) < fastMarshalScratchKeep {
		p.bufs = append(p.bufs, scratch[:0])
	}
	p.mu.Unlock()
}

// fastMarshalScratch encodes the payload into a reusable scratch buffer sized
// from the last observed payload length, then copies it into the output buffer
// in one exact-size Malloc. This removes the full BLength traversal that the
// exact-size path needs for every response. A size underestimate only panics
// inside the scratch slice bounds check, so the output buffer is never touched
// by a failed attempt. It reports false when the caller must fall back to the
// exact-size path.
func fastMarshalScratch(out bufiox.Writer, nw remote.NocopyWrite, key reflect.Type,
	methodName string, msgType remote.MessageType, seqID int32, msg thrift.FastCodec, beginLen int,
) (error, bool) {
	hint, ok := fastMarshalHint(key)
	if !ok {
		return nil, false
	}
	for attempt := 0; attempt < fastMarshalMaxAttempts; attempt++ {
		if hint <= 0 || hint > fastMarshalMaxHint {
			return nil, false
		}
		size := hint + hint/fastMarshalHintSlackDiv + fastMarshalHintSlackMin
		scratch := getFastMarshalScratch(size)
		written, panicked := 0, false
		func() {
			defer func() {
				if recover() != nil {
					panicked = true
				}
			}()
			written = msg.FastWriteNocopy(scratch, nil)
		}()
		if panicked {
			atomic.AddInt64(&fastMarshalRetries, 1)
			putFastMarshalScratch(scratch)
			hint *= 2
			continue
		}
		prior := out.WrittenLen()
		buf, err := out.Malloc(beginLen + written)
		if err != nil {
			putFastMarshalScratch(scratch)
			return perrors.NewProtocolErrorWithMsg(fmt.Sprintf("thrift marshal, Malloc failed: %s", err.Error())), true
		}
		offset := thrift.Binary.WriteMessageBegin(buf, methodName, thrift.TMessageType(msgType), seqID)
		copy(buf[offset:], scratch[:written])
		putFastMarshalScratch(scratch)
		// The Malloc was exact, so there is nothing to discard. Keep the ack
		// symmetric with the exact-size path for buffers that track it.
		if err := nw.MallocAck(prior + offset + written); err != nil {
			return err, true
		}
		storeFastMarshalHint(key, written)
		atomic.AddInt64(&fastMarshalHits, 1)
		return nil, true
	}
	atomic.AddInt64(&fastMarshalFallbacks, 1)
	return nil, false
}

// fastMarshalDirect encodes into the output writer's unpublished reservation
// instead of a scratch buffer. The message begin is reserved and written once;
// each payload attempt reserves a hinted slice and is either committed with
// MallocAck(prior+begin+written) or discarded with MallocAck(prior+begin). It
// reports false only when no hint exists, before touching the output.
func fastMarshalDirect(out bufiox.Writer, nw remote.NocopyWrite, key reflect.Type,
	methodName string, msgType remote.MessageType, seqID int32, msg thrift.FastCodec, beginLen int,
) (error, bool) {
	hint, ok := fastMarshalHint(key)
	if !ok || hint <= 0 || hint > fastMarshalMaxHint {
		return nil, false
	}
	prior := out.WrittenLen()
	hdr, err := out.Malloc(beginLen)
	if err != nil {
		return perrors.NewProtocolErrorWithMsg(fmt.Sprintf("thrift marshal, Malloc failed: %s", err.Error())), true
	}
	offset := thrift.Binary.WriteMessageBegin(hdr, methodName, thrift.TMessageType(msgType), seqID)
	for attempt := 0; attempt < fastMarshalMaxAttempts; attempt++ {
		if hint <= 0 || hint > fastMarshalMaxHint {
			break
		}
		size := hint + hint/fastMarshalDirectSlackDiv + fastMarshalDirectSlackMin
		payload, err := out.Malloc(size)
		if err != nil {
			return perrors.NewProtocolErrorWithMsg(fmt.Sprintf("thrift marshal, Malloc failed: %s", err.Error())), true
		}
		written, panicked := 0, false
		func() {
			defer func() {
				if recover() != nil {
					panicked = true
				}
			}()
			written = msg.FastWriteNocopy(payload, nil)
		}()
		if panicked {
			atomic.AddInt64(&fastMarshalRetries, 1)
			if err := nw.MallocAck(prior + offset); err != nil {
				return err, true
			}
			hint *= 2
			continue
		}
		if err := nw.MallocAck(prior + offset + written); err != nil {
			return err, true
		}
		storeFastMarshalHint(key, written)
		atomic.AddInt64(&fastMarshalHits, 1)
		return nil, true
	}
	// Retry budget exhausted: keep the header and write the exact payload.
	payloadLen := msg.BLength()
	payload, err := out.Malloc(payloadLen)
	if err != nil {
		return perrors.NewProtocolErrorWithMsg(fmt.Sprintf("thrift marshal, Malloc failed: %s", err.Error())), true
	}
	_ = msg.FastWriteNocopy(payload, nw)
	if err := nw.MallocAck(prior + offset + payloadLen); err != nil {
		return err, true
	}
	storeFastMarshalHint(key, payloadLen)
	atomic.AddInt64(&fastMarshalFallbacks, 1)
	return nil, true
}

// encodeFastThrift encode with the FastCodec way
func fastMarshal(out bufiox.Writer, methodName string, msgType remote.MessageType, seqID int32, msg thrift.FastCodec) error {
	nw, _ := out.(remote.NocopyWrite)
	// nocopy write is a special implementation of linked buffer, only bytebuffer implement NocopyWrite do FastWrite
	msgBeginLen := thrift.Binary.MessageBeginLength(methodName)
	// The exact-size path needs a full BLength walk over the message. For
	// responses with thousands of nested records that walk is a measurable
	// share of the request CPU, so encode into a size-hinted scratch buffer
	// and copy it out with the actual length instead.
	if nw != nil && fastMarshalEstimateOn() {
		if fastMarshalDirectOn() {
			if err, done := fastMarshalDirect(out, nw, reflect.TypeOf(msg), methodName, msgType, seqID, msg, msgBeginLen); done {
				return err
			}
		} else if err, done := fastMarshalScratch(out, nw, reflect.TypeOf(msg), methodName, msgType, seqID, msg, msgBeginLen); done {
			return err
		}
	}
	payloadLen := msg.BLength()
	if nw != nil {
		// Seed the next estimate with the exact size we just paid to compute.
		storeFastMarshalHint(reflect.TypeOf(msg), payloadLen)
	}
	buf, err := out.Malloc(msgBeginLen + payloadLen)
	if err != nil {
		return perrors.NewProtocolErrorWithMsg(fmt.Sprintf("thrift marshal, Malloc failed: %s", err.Error()))
	}
	// If fast write enabled, the underlying buffer maybe large than the correct buffer,
	// so we need to save the mallocLen before fast write and correct the real mallocLen after codec
	mallocLen := out.WrittenLen()
	offset := thrift.Binary.WriteMessageBegin(buf, methodName, thrift.TMessageType(msgType), seqID)
	_ = msg.FastWriteNocopy(buf[offset:], nw)
	if nw == nil {
		// if nw is nil, FastWrite will act in Copy mode.
		return nil
	}
	return nw.MallocAck(mallocLen)
}

func fastUnmarshal(trans bufiox.Reader, data interface{}, dataLen int) error {
	msg := data.(thrift.FastCodec)
	if dataLen > 0 {
		buf, err := trans.Next(dataLen)
		if err != nil {
			return remote.NewTransError(remote.ProtocolError, err)
		}
		_, err = msg.FastRead(buf)
		if err != nil {
			return remote.NewTransError(remote.ProtocolError, err)
		}
		return nil
	}
	buf, err := skipThriftStruct(trans)
	if err != nil {
		return err
	}
	_, err = msg.FastRead(buf)
	if err != nil {
		return remote.NewTransError(remote.ProtocolError, err).AppendMessage("caught in FastCodec using SkipDecoder Buffer")
	}
	return err
}

// NOTE: only used by `marshalThriftData`
func fastMarshalData(data interface{}) (buf []byte, err error) {
	msg := data.(thrift.FastCodec)
	payloadSize := msg.BLength()
	payload := safemcache.Malloc(payloadSize)
	msg.FastWriteNocopy(payload, nil)
	return payload, nil
}
