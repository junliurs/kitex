//go:build proxyless

package transmeta

import (
	"context"
	"testing"

	"github.com/bytedance/gopkg/cloud/metainfo"

	"github.com/cloudwego/kitex/internal/test"
	"github.com/cloudwego/kitex/pkg/remote"
)

func TestProxylessClientReadMetainfoOwnsBackwardValues(t *testing.T) {
	msg := proxylessTestMessage(t, remote.Reply)
	h := remote.AccessHeaders(msg.TransInfo())
	h.SetString("hello", "world")
	h.SetString(metainfo.PrefixTransient+"tk", "tv")

	ctx := metainfo.WithBackwardValues(context.Background())
	ctx, err := MetainfoClientHandler.ReadMeta(ctx, msg)
	test.Assert(t, err == nil)
	kvs := metainfo.RecvAllBackwardValues(ctx)
	test.Assert(t, len(kvs) == 2 && kvs["hello"] == "world" && kvs[metainfo.PrefixTransient+"tk"] == "tv", kvs)

	// Mutating the block must not change values already delivered to the context.
	h.SetString("hello", "changed")
	v, ok := metainfo.RecvBackwardValue(ctx, "hello")
	test.Assert(t, ok && v == "world", v)
}

func TestProxylessClientReadMetainfoWithoutReceiver(t *testing.T) {
	msg := proxylessTestMessage(t, remote.Reply)
	remote.AccessHeaders(msg.TransInfo()).SetString("hello", "world")
	ctx, err := MetainfoClientHandler.ReadMeta(context.Background(), msg)
	test.Assert(t, err == nil)
	test.Assert(t, metainfo.RecvAllBackwardValues(ctx) == nil)
}
