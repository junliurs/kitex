//go:build linux

package server_test

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"testing"
	"time"

	"github.com/cloudwego/gopkg/protocol/ttheader"
	"github.com/cloudwego/kitex/internal/mocks"
	"github.com/cloudwego/kitex/pkg/remote"
	"github.com/cloudwego/kitex/pkg/remote/codec"
	thriftCodec "github.com/cloudwego/kitex/pkg/remote/codec/thrift"
	"github.com/cloudwego/kitex/pkg/rpcinfo"
	"github.com/cloudwego/kitex/pkg/serviceinfo"
	"github.com/cloudwego/kitex/server"
	"github.com/cloudwego/kitex/transport"
)

type deferredServerLifecycle struct {
	started   chan string
	completed chan completedCall
}

type completedCall struct {
	started, finished int32
	method            string
}

func (*deferredServerLifecycle) ClientPrepare(context.Context, *remote.UnaryCall) error  { return nil }
func (*deferredServerLifecycle) ClientFinish(context.Context, *remote.UnaryCall) error   { return nil }
func (*deferredServerLifecycle) ServerResponse(context.Context, *remote.UnaryCall) error { return nil }

func (l *deferredServerLifecycle) ServerBegin(_ context.Context, call *remote.UnaryCall) error {
	ri := call.Request.RPCInfo()
	prior, _ := ri.To().Tag("per-request-tag")
	l.started <- prior
	call.State = ri.Invocation().SeqID()
	return rpcinfo.AsMutableEndpointInfo(ri.To()).SetTag("per-request-tag", "set by this request")
}

func (l *deferredServerLifecycle) ServerComplete(_ context.Context, call *remote.UnaryCall) error {
	inv := call.Request.RPCInfo().Invocation()
	l.completed <- completedCall{call.State.(int32), inv.SeqID(), inv.MethodName()}
	return nil
}

func TestDeferredWriteKeepsRPCInfoUntilCompletion(t *testing.T) {
	if !rpcinfo.PoolEnabled() {
		t.Skip("requires RPCInfo pooling")
	}
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	lifecycle := &deferredServerLifecycle{started: make(chan string, 2), completed: make(chan completedCall, 2)}
	s := server.NewServer(server.WithListener(listener), server.WithUnaryLifecycle(lifecycle))
	service := *mocks.ServiceInfo()
	const secondMethod = "other"
	service.Methods = map[string]serviceinfo.MethodInfo{
		mocks.MockMethod: service.Methods[mocks.MockMethod],
		secondMethod:     service.Methods[mocks.MockMethod],
	}
	if err := s.RegisterService(&service, mocks.MyServiceHandler()); err != nil {
		t.Fatal(err)
	}
	stopped := make(chan error, 1)
	go func() { stopped <- s.Run() }()
	defer func() {
		if err := s.Stop(); err != nil {
			t.Error(err)
		}
		select {
		case err := <-stopped:
			if err != nil {
				t.Error(err)
			}
		case <-time.After(time.Second):
			t.Error("server did not stop")
		}
	}()

	peer, err := net.DialTimeout("tcp4", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	if err := peer.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		t.Fatal(err)
	}
	methodNames := []string{mocks.MockMethod, secondMethod}
	var requests []byte
	for i, name := range methodNames {
		ri := rpcinfo.NewRPCInfoWithInlineFields()
		inv := ri.Invocation().(rpcinfo.InvocationSetter)
		inv.SetSeqID(int32(i + 1))
		inv.SetMethodName(name)
		inv.SetServiceName(mocks.MockServiceName)
		inv.SetMethodInfo(service.Methods[name])
		cfg := rpcinfo.AsMutableRPCConfig(ri.Config())
		cfg.SetTransportProtocol(transport.TTHeaderFramed)
		cfg.SetPayloadCodec(serviceinfo.Thrift)
		msg := remote.NewMessage(mocks.NewMockArgs(), ri, remote.Call, remote.Client)
		msg.SetPayloadCodec(thriftCodec.NewThriftCodec())
		buf := remote.NewReaderWriterBuffer(256)
		if err := codec.NewDefaultCodec().Encode(context.Background(), msg, buf); err != nil {
			t.Fatal(err)
		}
		frame, err := buf.Bytes()
		if err != nil {
			t.Fatal(err)
		}
		requests = append(requests, frame...)
		buf.Release(nil)
		remote.RecycleMessage(msg)
		rpcinfo.PutRPCInfo(ri)
	}
	// Both requests can be read by one OnRequest batch.
	if _, err := peer.Write(requests); err != nil {
		t.Fatal(err)
	}
	for i, name := range methodNames {
		seq := int32(i + 1)
		var length [4]byte
		if _, err := io.ReadFull(peer, length[:]); err != nil {
			t.Fatal(err)
		}
		reply := make([]byte, 4+binary.BigEndian.Uint32(length[:]))
		copy(reply, length[:])
		if _, err := io.ReadFull(peer, reply[4:]); err != nil {
			t.Fatal(err)
		}
		header, err := ttheader.DecodeFromBytes(context.Background(), reply)
		if err != nil || header.SeqID != seq {
			t.Fatalf("reply %d: sequence %d, error %v", seq, header.SeqID, err)
		}
		select {
		case prior := <-lifecycle.started:
			if prior != "" {
				t.Fatalf("request %d inherited the previous tag %q", seq, prior)
			}
		case <-time.After(time.Second):
			t.Fatal("ServerBegin was not called")
		}
		select {
		case got := <-lifecycle.completed:
			if want := (completedCall{seq, seq, name}); got != want {
				t.Fatalf("ServerComplete got %+v, want %+v", got, want)
			}
		case <-time.After(time.Second):
			t.Fatal("ServerComplete was not called")
		}
	}
}
