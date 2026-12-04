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

type syncFlushCodec struct{}

func (syncFlushCodec) Name() string { return "sync-flush" }

func (syncFlushCodec) Encode(context.Context, remote.Message, remote.ByteBuffer) error {
	return nil
}

func (syncFlushCodec) Decode(context.Context, remote.Message, remote.ByteBuffer) error {
	return nil
}

func (syncFlushCodec) PrepareUnaryWire(context.Context, remote.Message, *remote.UnaryCall) error {
	return nil
}

type syncFlushLifecycle struct {
	called bool
	err    error
}

func (*syncFlushLifecycle) ClientPrepare(context.Context, *remote.UnaryCall) error { return nil }
func (*syncFlushLifecycle) ClientFinish(context.Context, *remote.UnaryCall) error  { return nil }
func (*syncFlushLifecycle) ServerBegin(context.Context, *remote.UnaryCall) error   { return nil }
func (*syncFlushLifecycle) ServerResponse(context.Context, *remote.UnaryCall) error {
	return nil
}

func (l *syncFlushLifecycle) ServerComplete(_ context.Context, c *remote.UnaryCall) error {
	l.called = true
	l.err = c.Err
	return nil
}

// syncFlushConn adds the optional synchronous flush used by the server write
// path on top of the netpoll connection mock.
type syncFlushConn struct {
	*MockNetpollConn
	err    error
	called bool
}

func (c *syncFlushConn) FlushSync() error {
	c.called = true
	return c.err
}

func newSyncFlushHandler(t *testing.T, lifecycle *syncFlushLifecycle) remote.ServerTransHandler {
	t.Helper()
	handler, err := trans.NewDefaultSvrTransHandler(&remote.ServerOption{
		Codec:       syncFlushCodec{},
		SvcSearcher: mocksremote.NewDefaultSvcSearcher(),
		Option:      remote.Option{UnaryLifecycle: lifecycle},
	}, NewNetpollConnExtension())
	if err != nil {
		t.Fatal(err)
	}
	return handler
}

func newSyncFlushConn(flushErr error) *syncFlushConn {
	return &syncFlushConn{
		MockNetpollConn: &MockNetpollConn{
			Conn: mocks.Conn{
				RemoteAddrFunc: func() net.Addr {
					return utils.NewNetAddr("tcp", "test addr")
				},
			},
			WriterFunc: func() netpoll.Writer {
				return &MockNetpollWriter{FlushFunc: func() error { return nil }}
			},
		},
		err: flushErr,
	}
}

func newSyncFlushMessage() remote.Message {
	ri := rpcinfo.NewRPCInfo(
		rpcinfo.EmptyEndpointInfo(),
		nil,
		rpcinfo.NewInvocation("", "mock"),
		rpcinfo.NewRPCConfig(),
		rpcinfo.NewRPCStats(),
	)
	return remote.NewMessageWithSharedHeaders(nil, ri, remote.Reply, remote.Server, false)
}

// The adaptive transport defers Flush to the batch epilogue. A governed server
// write must wait for the real send result, so ServerComplete sees the failure
// instead of completing the request as a success.
func TestServerWriteCompletesWithSyncFlushError(t *testing.T) {
	flushErr := errors.New("connection write timeout")
	lifecycle := &syncFlushLifecycle{}
	handler := newSyncFlushHandler(t, lifecycle)
	conn := newSyncFlushConn(flushErr)

	call := remote.NewUnaryCall(lifecycle)
	call.Started = true
	ctx := remote.WithUnaryCall(context.Background(), call)

	_, err := handler.Write(ctx, conn, newSyncFlushMessage())
	if !errors.Is(err, flushErr) {
		t.Fatalf("Write error %v, want %v", err, flushErr)
	}
	if !conn.called {
		t.Fatal("Write did not use the synchronous flush")
	}
	if !lifecycle.called || !errors.Is(lifecycle.err, flushErr) {
		t.Fatalf("ServerComplete err %v, want %v", lifecycle.err, flushErr)
	}
}

// Without a governed call the deferred flush is kept, so the batch epilogue
// still owns the send.
func TestServerWriteKeepsDeferredFlushWithoutCall(t *testing.T) {
	lifecycle := &syncFlushLifecycle{}
	handler := newSyncFlushHandler(t, lifecycle)
	conn := newSyncFlushConn(errors.New("unused"))

	if _, err := handler.Write(context.Background(), conn, newSyncFlushMessage()); err != nil {
		t.Fatal(err)
	}
	if conn.called {
		t.Fatal("Write used the synchronous flush without a governed call")
	}
	if lifecycle.called {
		t.Fatal("ServerComplete ran without a governed call")
	}
}
