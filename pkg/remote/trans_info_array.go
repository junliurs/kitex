//go:build proxyless

package remote

import (
	"github.com/cloudwego/kitex/pkg/rpcinfo"
	"github.com/cloudwego/kitex/pkg/serviceinfo"
)

const ProxylessBuild = true

// TransInfo contains transport information. The proxyless build exposes only
// the lifetime methods; header access goes through HeaderAccess.
type TransInfo interface {
	Recycle()
}

func newTransInfo() interface{} {
	return &transInfo{}
}

func initTransInfo(ti *transInfo, ri rpcinfo.RPCInfo, msgType MessageType) {
	ti.initForMessage(ri, msgType)
}

func (ti *transInfo) initForMessage(ri rpcinfo.RPCInfo, msgType MessageType) {
	if !proxylessArrayMessage(ri, msgType) {
		ti.shared = nil
		return
	}
	if ti.sharedBuffer == nil {
		ti.sharedBuffer = new(sharedFields)
	}
	ti.shared = ti.sharedBuffer
	ti.shared.response = msgType == Reply || msgType == Exception
	ti.shared.reset()
}

func proxylessArrayMessage(ri rpcinfo.RPCInfo, msgType MessageType) bool {
	if ri == nil || ri.Config() == nil || ri.Config().PayloadCodec() != serviceinfo.Thrift {
		return false
	}
	if msgType != Call && msgType != Reply && msgType != Exception {
		return false
	}
	if inv := ri.Invocation(); inv != nil {
		if m := inv.MethodInfo(); m != nil && (m.OneWay() || m.StreamingMode() != serviceinfo.StreamingNone) {
			return false
		}
	}
	return true
}
