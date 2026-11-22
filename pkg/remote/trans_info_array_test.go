//go:build proxyless

package remote

import (
	"context"
	"testing"

	"github.com/cloudwego/gopkg/bufiox"

	"github.com/cloudwego/kitex/pkg/rpcinfo"
	"github.com/cloudwego/kitex/pkg/serviceinfo"
)

func proxylessTestRPCInfo(codec serviceinfo.PayloadCodec) rpcinfo.RPCInfo {
	inv := rpcinfo.NewInvocation("svc", "method")
	cfg := rpcinfo.NewRPCConfig()
	rpcinfo.AsMutableRPCConfig(cfg).SetPayloadCodec(codec)
	return rpcinfo.NewRPCInfo(nil, nil, inv, cfg, nil)
}

func TestInitForMessageSelectsShared(t *testing.T) {
	for _, test := range []struct {
		name    string
		codec   serviceinfo.PayloadCodec
		msgType MessageType
		shared  bool
	}{
		{name: "thrift-call", codec: serviceinfo.Thrift, msgType: Call, shared: true},
		{name: "thrift-reply", codec: serviceinfo.Thrift, msgType: Reply, shared: true},
		{name: "protobuf-call", codec: serviceinfo.Protobuf, msgType: Call, shared: false},
		{name: "oneway", codec: serviceinfo.Thrift, msgType: Oneway, shared: false},
	} {
		t.Run(test.name, func(t *testing.T) {
			msg := NewMessage(nil, proxylessTestRPCInfo(test.codec), test.msgType, Client)
			defer RecycleMessage(msg)
			if got := AccessHeaders(msg.TransInfo()).SharedFields(); got != test.shared {
				t.Fatalf("shared=%v, want %v", got, test.shared)
			}
		})
	}
}

func TestProxylessMapMessageDecodesHeaders(t *testing.T) {
	msg := NewMessage(nil, proxylessTestRPCInfo(serviceinfo.Protobuf), Call, Client)
	defer RecycleMessage(msg)
	h := AccessHeaders(msg.TransInfo())
	if h.SharedFields() {
		t.Fatal("protobuf message used the shared block")
	}
	wire := primaryTestWire(t, map[uint16]string{3: "caller"}, map[string]string{"field": "value"})
	if _, err := h.DecodeTTHeader(context.Background(), bufiox.NewBytesReader(wire)); err != nil {
		t.Fatal(err)
	}
	if h.Int(3) != "caller" || h.String("field") != "value" {
		t.Fatal("map fallback lost decoded headers")
	}
}
