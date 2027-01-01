package remote

import (
	"github.com/cloudwego/kitex/pkg/rpcinfo"
	"github.com/cloudwego/kitex/pkg/serviceinfo"
)

func proxylessArrayMessage(ri rpcinfo.RPCInfo, msgType MessageType) bool {
	if ri == nil || ri.Config() == nil ||
		(ri.Config().PayloadCodec() != serviceinfo.Thrift && ri.Config().PayloadCodec() != serviceinfo.Protobuf) {
		return false
	}
	if msgType != Call && msgType != Reply && msgType != Exception && msgType != Oneway {
		return false
	}
	if inv := ri.Invocation(); inv != nil {
		if m := inv.MethodInfo(); m != nil && m.StreamingMode() != serviceinfo.StreamingNone {
			return false
		}
	}
	return true
}
