/*
 * Copyright 2021 CloudWeGo Authors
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

package netpoll

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/cloudwego/netpoll"

	"github.com/cloudwego/kitex/internal/mocks"
	mocksremote "github.com/cloudwego/kitex/internal/mocks/remote"
	"github.com/cloudwego/kitex/pkg/remote"
	"github.com/cloudwego/kitex/pkg/remote/trans"
	"github.com/cloudwego/kitex/pkg/rpcinfo"
	"github.com/cloudwego/kitex/pkg/utils"
)

type flushCodec struct{}

func (flushCodec) Name() string { return "flush" }

func (flushCodec) Encode(context.Context, remote.Message, remote.ByteBuffer) error {
	return nil
}

func (flushCodec) Decode(context.Context, remote.Message, remote.ByteBuffer) error {
	return nil
}

func (flushCodec) PrepareUnaryWire(context.Context, remote.Message, *remote.UnaryCall) error {
	return nil
}

type flushLifecycle struct {
	called bool
	err    error
}

func (*flushLifecycle) ClientPrepare(context.Context, *remote.UnaryCall) error { return nil }
func (*flushLifecycle) ClientFinish(context.Context, *remote.UnaryCall) error  { return nil }
func (*flushLifecycle) ServerBegin(context.Context, *remote.UnaryCall) error   { return nil }
func (*flushLifecycle) ServerResponse(context.Context, *remote.UnaryCall) error {
	return nil
}

func (l *flushLifecycle) ServerComplete(_ context.Context, c *remote.UnaryCall) error {
	l.called = true
	l.err = c.Err
	return nil
}

// flushWriter reports the write result either immediately or through the
// deferred completion used by the batch transport.
type flushWriter struct {
	*MockNetpollWriter
	deferred bool
	err      error
	done     func(error)
	called   bool
}

func (w *flushWriter) FlushDeferred(done func(error)) (bool, error) {
	w.called = true
	if w.deferred {
		w.done = done
		return true, nil
	}
	return false, w.err
}

func newFlushHandler(t *testing.T, lifecycle *flushLifecycle) remote.ServerTransHandler {
	t.Helper()
	handler, err := trans.NewDefaultSvrTransHandler(&remote.ServerOption{
		Codec:       flushCodec{},
		SvcSearcher: mocksremote.NewDefaultSvcSearcher(),
		Option:      remote.Option{UnaryLifecycle: lifecycle},
		InitOrResetRPCInfoFunc: func(ri rpcinfo.RPCInfo, _ net.Addr) rpcinfo.RPCInfo {
			return ri
		},
	}, NewNetpollConnExtension())
	if err != nil {
		t.Fatal(err)
	}
	return handler
}

func newFlushConn(writer *flushWriter) *MockNetpollConn {
	return &MockNetpollConn{
		Conn: mocks.Conn{
			RemoteAddrFunc: func() net.Addr {
				return utils.NewNetAddr("tcp", "test addr")
			},
		},
		WriterFunc: func() netpoll.Writer { return writer },
	}
}

func newFlushMessage() remote.Message {
	ri := rpcinfo.NewRPCInfo(
		rpcinfo.EmptyEndpointInfo(),
		nil,
		rpcinfo.NewInvocation("", "mock"),
		rpcinfo.NewRPCConfig(),
		rpcinfo.NewRPCStats(),
	)
	return remote.NewMessageWithSharedHeaders(nil, ri, remote.Reply, remote.Server, false)
}

// A non-batching transport reports the write result before returning, and the
// lifecycle completes with that error.
func TestServerWriteCompletesWithFlushError(t *testing.T) {
	flushErr := errors.New("connection write timeout")
	lifecycle := &flushLifecycle{}
	handler := newFlushHandler(t, lifecycle)
	writer := &flushWriter{MockNetpollWriter: &MockNetpollWriter{}, err: flushErr}
	conn := newFlushConn(writer)

	call := remote.NewUnaryCall(lifecycle)
	call.Started = true
	ctx := remote.WithUnaryCall(context.Background(), call)

	_, err := handler.Write(ctx, conn, newFlushMessage())
	if !errors.Is(err, flushErr) {
		t.Fatalf("Write error %v, want %v", err, flushErr)
	}
	if !writer.called {
		t.Fatal("Write did not use the flush capability")
	}
	if !lifecycle.called || !errors.Is(lifecycle.err, flushErr) {
		t.Fatalf("ServerComplete err %v, want %v", lifecycle.err, flushErr)
	}
}

// A batching transport owns the write. Write must not complete the lifecycle
// or flush a second time; the batch result completes it.
func TestServerWriteDefersCompletionToFlushResult(t *testing.T) {
	lifecycle := &flushLifecycle{}
	handler := newFlushHandler(t, lifecycle)
	writer := &flushWriter{MockNetpollWriter: &MockNetpollWriter{}, deferred: true}
	conn := newFlushConn(writer)

	call := remote.NewUnaryCall(lifecycle)
	call.Started = true
	ctx := remote.WithUnaryCall(context.Background(), call)

	if _, err := handler.Write(ctx, conn, newFlushMessage()); err != nil {
		t.Fatal(err)
	}
	if !writer.called || writer.done == nil {
		t.Fatal("Write did not register the deferred completion")
	}
	if !call.WriteDeferred {
		t.Fatal("Write did not mark the call as deferred")
	}
	if lifecycle.called {
		t.Fatal("lifecycle completed before the write result")
	}

	flushErr := errors.New("connection write timeout")
	writer.done(flushErr)
	if !lifecycle.called || !errors.Is(lifecycle.err, flushErr) {
		t.Fatalf("ServerComplete err %v, want %v", lifecycle.err, flushErr)
	}
	if call.Started {
		t.Fatal("deferred call was not recycled")
	}
}
