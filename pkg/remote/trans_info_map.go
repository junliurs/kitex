//go:build !proxyless

package remote

import "github.com/cloudwego/kitex/pkg/rpcinfo"

const ProxylessBuild = false

// TransInfo contains transport information.
type TransInfo interface {
	TransStrInfo() map[string]string
	TransIntInfo() map[uint16]string
	PutTransIntInfo(map[uint16]string)
	PutTransStrInfo(kvInfo map[string]string)
	Recycle()
}

func newTransInfo() interface{} {
	return &transInfo{}
}

func initTransInfo(ti *transInfo, ri rpcinfo.RPCInfo, msgType MessageType) {}
