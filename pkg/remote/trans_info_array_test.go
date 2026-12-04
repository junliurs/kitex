package remote

import (
	"context"
	"testing"

	"github.com/cloudwego/gopkg/bufiox"
	"github.com/cloudwego/gopkg/protocol/ttheader"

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
			msg := NewMessageWithSharedHeaders(nil, proxylessTestRPCInfo(test.codec), test.msgType, Client, true)
			defer RecycleMessage(msg)
			if got := Headers(msg).SharedFields(); got != test.shared {
				t.Fatalf("shared=%v, want %v", got, test.shared)
			}
		})
	}
}

func TestProxylessMapMessageDecodesHeaders(t *testing.T) {
	msg := NewMessageWithSharedHeaders(nil, proxylessTestRPCInfo(serviceinfo.Protobuf), Call, Client, true)
	defer RecycleMessage(msg)
	h := Headers(msg)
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

func expectLegacyPanic(t *testing.T, f func()) {
	t.Helper()
	defer func() {
		if r := recover(); r != legacyHeaderPanic {
			t.Fatalf("legacy header access panic = %v", r)
		}
	}()
	f()
}

func TestRuntimeHeadersUseOneRepresentation(t *testing.T) {
	ri := proxylessTestRPCInfo(serviceinfo.Thrift)
	wire := primaryTestWire(t, map[uint16]string{32: "id32"}, map[string]string{ttheader.GDPRToken: "token"})
	for _, role := range []RPCRole{Server, Client} {
		for _, shared := range []bool{false, true, false, true} {
			msg := NewMessageWithSharedHeaders(nil, ri, Call, role, shared)
			h := Headers(msg)
			if !h.Available() || h.SharedFields() != shared || accessLen(h) != 0 {
				t.Fatal("empty message in wrong mode")
			}
			if _, err := h.DecodeTTHeader(context.Background(), bufiox.NewBytesReader(wire)); err != nil {
				t.Fatal(err)
			}
			ti := msg.(*message).transInfo
			if h.Int(32) != "id32" || h.String(ttheader.GDPRToken) != "token" {
				t.Fatal("lost one of the ACL headers")
			}
			if shared {
				legacy := msg.TransInfo()
				if h != AccessHeaders(legacy) {
					t.Fatal("the two header APIs disagree")
				}
				expectLegacyPanic(t, func() { _ = legacy.TransIntInfo() })
				expectLegacyPanic(t, func() { _ = legacy.TransStrInfo() })
				expectLegacyPanic(t, func() { legacy.PutTransIntInfo(map[uint16]string{32: "changed"}) })
				expectLegacyPanic(t, func() { legacy.PutTransStrInfo(map[string]string{"key": "changed"}) })
				expectLegacyPanic(t, func() { legacy.PutTransIntInfo(nil) })
				expectLegacyPanic(t, func() { legacy.PutTransStrInfo(nil) })
				if ti.intInfo != nil || ti.strInfo != nil || !h.SharedFields() {
					t.Fatal("array message created a map")
				}
			} else {
				legacy := msg.TransInfo()
				legacy.PutTransIntInfo(nil)
				legacy.PutTransStrInfo(nil)
				legacy.PutTransIntInfo(map[uint16]string{42: "set-int"})
				legacy.PutTransStrInfo(map[string]string{"set-string": "legacy"})
				if h.Int(42) != "set-int" || h.String("set-string") != "legacy" {
					t.Fatal("map setter writes were lost")
				}
				legacy.TransIntInfo()[32] = "legacy"
				h.SetString("shared-api", "new")
				if ti.sharedBuffer != nil || h.Int(32) != "legacy" || legacy.TransStrInfo()["shared-api"] != "new" {
					t.Fatal("map writes diverged or allocated native storage")
				}
			}
			msg.Recycle()
		}
	}
}

func TestRuntimeHeadersDecodeIntoNonemptyBlock(t *testing.T) {
	ri := proxylessTestRPCInfo(serviceinfo.Thrift)
	msg := NewMessageWithSharedHeaders(nil, ri, Call, Server, true)
	defer msg.Recycle()
	h := Headers(msg)
	h.SetString("prior", "original")
	wire := primaryTestWire(t, map[uint16]string{32: "id32"}, map[string]string{"prior": "updated", ttheader.GDPRToken: "token"})
	if _, err := h.DecodeTTHeader(context.Background(), bufiox.NewBytesReader(wire[:len(wire)-1])); err == nil || h.String("prior") != "original" || accessLen(h) != 1 {
		t.Fatal("failed decode partially updated the block")
	}
	if _, err := h.DecodeTTHeader(context.Background(), bufiox.NewBytesReader(wire)); err != nil {
		t.Fatal(err)
	}
	ti := msg.(*message).transInfo
	if !h.SharedFields() || ti.intInfo != nil || ti.strInfo != nil || h.String("prior") != "updated" || h.Int(32) != "id32" || h.String(ttheader.GDPRToken) != "token" {
		t.Fatal("failed to merge verified fields into the original block")
	}
}
