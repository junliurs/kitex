//go:build proxyless

package transmeta

import (
	"context"
	"testing"

	"github.com/bytedance/gopkg/cloud/metainfo"

	"github.com/cloudwego/kitex/internal/test"
	"github.com/cloudwego/kitex/pkg/remote"
	"github.com/cloudwego/kitex/pkg/rpcinfo"
	"github.com/cloudwego/kitex/pkg/serviceinfo"
)

func proxylessTestMessage(t *testing.T, msgType remote.MessageType) remote.Message {
	t.Helper()
	ri := rpcinfo.NewRPCInfo(nil, nil, rpcinfo.NewInvocation("", ""), rpcinfo.NewRPCConfig(), rpcinfo.NewRPCStats())
	rpcinfo.AsMutableRPCConfig(ri.Config()).SetPayloadCodec(serviceinfo.Thrift)
	return remote.NewMessage(nil, ri, msgType, remote.Client)
}

func TestProxylessServerReadMetainfoFiltersBeforeClone(t *testing.T) {
	msg := proxylessTestMessage(t, remote.Call)
	h := remote.AccessHeaders(msg.TransInfo())
	h.SetString("plain", "dropped")
	h.SetString(metainfo.PrefixTransient+"tk", "tv")
	h.SetString(metainfo.PrefixPersistent+"pk", "pv")
	h.SetString(metainfo.PrefixTransientUpstream+"uk", "uv")

	ctx, err := MetainfoServerHandler.ReadMeta(context.Background(), msg)
	test.Assert(t, err == nil)

	tvs := metainfo.GetAllValues(ctx)
	pvs := metainfo.GetAllPersistentValues(ctx)
	test.Assert(t, len(tvs) == 2 && tvs["tk"] == "tv" && tvs["uk"] == "uv", tvs)
	test.Assert(t, len(pvs) == 1 && pvs["pk"] == "pv", pvs)
	_, ok := metainfo.GetValue(ctx, "plain")
	test.Assert(t, !ok, "non-metainfo header leaked into context")
}
