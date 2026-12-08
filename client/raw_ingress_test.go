package client_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cloudwego/kitex/client"
	"github.com/cloudwego/kitex/internal/mocks/thrift"
	"github.com/cloudwego/kitex/internal/mocks/thrift/testservice"
	"github.com/cloudwego/kitex/pkg/remote"
	"github.com/cloudwego/kitex/transport"
)

// TestUnaryLifecycleAcceptsRawThriftIngress covers the MeshLib server parity
// with the sidecar: a lifecycle-enabled server must accept bare Framed and
// Buffered (PurePayload) Thrift requests even though the lifecycle itself only
// needs the decoded message and wire metadata.
func TestUnaryLifecycleAcceptsRawThriftIngress(t *testing.T) {
	var begins, completes atomic.Int32
	hooks := &unaryHooks{
		begin: func(context.Context, *remote.UnaryCall) error {
			begins.Add(1)
			return nil
		},
		complete: func(context.Context, *remote.UnaryCall) error {
			completes.Add(1)
			return nil
		},
	}
	addr, handler := startUnaryServer(t, hooks)

	t.Run("framed", func(t *testing.T) {
		cli := unaryClientWithProtocol(t, addr, &unaryHooks{}, transport.Framed)
		for i := 0; i < 2; i++ {
			resp, err := cli.EchoPingPong(context.Background(), &thrift.Request{Message: "framed"})
			if err != nil {
				t.Fatalf("request %d: %v", i, err)
			}
			if resp.Message != "echo:framed" {
				t.Fatalf("request %d: response = %q", i, resp.Message)
			}
		}
	})

	t.Run("buffered", func(t *testing.T) {
		// A plain client has no lifecycle of its own; the server still runs
		// the configured one. PurePayload is the Buffered Thrift wire.
		cli, err := testservice.NewClient("raw.buffered",
			client.WithHostPorts(addr),
			client.WithTransportProtocol(transport.PurePayload),
			client.WithRPCTimeout(time.Second),
		)
		if err != nil {
			t.Fatal(err)
		}
		for i := 0; i < 2; i++ {
			resp, err := cli.EchoPingPong(context.Background(), &thrift.Request{Message: "buffered"})
			if err != nil {
				t.Fatalf("request %d: %v", i, err)
			}
			if resp.Message != "echo:buffered" {
				t.Fatalf("request %d: response = %q", i, resp.Message)
			}
		}
	})

	if got := handler.calls.Load(); got != 4 {
		t.Fatalf("handler calls = %d, want 4", got)
	}
	if got := begins.Load(); got != 4 {
		t.Fatalf("ServerBegin calls = %d, want 4", got)
	}
	if got := completes.Load(); got != 4 {
		t.Fatalf("ServerComplete calls = %d, want 4", got)
	}
}
