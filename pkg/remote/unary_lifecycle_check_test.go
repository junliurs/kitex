package remote

import (
	"errors"
	"testing"

	"github.com/cloudwego/kitex/pkg/rpcinfo"
	"github.com/cloudwego/kitex/pkg/serviceinfo"
	"github.com/cloudwego/kitex/transport"
)

func TestCheckUnaryLifecycleTransport(t *testing.T) {
	for _, test := range []struct {
		name  string
		codec serviceinfo.PayloadCodec
		tp    transport.Protocol
		ok    bool
	}{
		{"TTHeader", serviceinfo.Thrift, transport.TTHeader, true},
		{"TTHeaderFramed", serviceinfo.Thrift, transport.TTHeaderFramed, true},
		{"Framed", serviceinfo.Thrift, transport.Framed, true},
		{"PurePayload", serviceinfo.Thrift, transport.PurePayload, false},
		{"GRPC", serviceinfo.Thrift, transport.GRPC, false},
		{"Protobuf", serviceinfo.Protobuf, transport.TTHeaderFramed, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := rpcinfo.NewRPCConfig()
			mcfg := rpcinfo.AsMutableRPCConfig(cfg)
			mcfg.SetPayloadCodec(test.codec)
			_ = mcfg.SetTransportProtocol(transport.PurePayload)
			_ = mcfg.SetTransportProtocol(test.tp)
			ri := rpcinfo.NewRPCInfo(nil, nil, rpcinfo.NewInvocation("svc", "method"), cfg, nil)
			err := CheckUnaryLifecycle(ri)
			if test.ok != (err == nil) || (err != nil && !errors.Is(err, ErrUnaryLifecycleProtocol)) {
				t.Fatalf("transport %v codec %v: err=%v", test.tp, test.codec, err)
			}
		})
	}
}
