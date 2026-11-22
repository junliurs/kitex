//go:build !proxyless

package transmeta

import (
	"strings"

	"github.com/bytedance/gopkg/cloud/metainfo"

	"github.com/cloudwego/kitex/pkg/remote"
)

func mergeMetaString(msg remote.Message, kvs map[string]string) {
	if h := remote.AccessHeaders(msg.TransInfo()); h.SharedFields() {
		h.MergeString(kvs)
		return
	}
	msg.TransInfo().PutTransStrInfo(kvs)
}

func metaStringValues(info remote.TransInfo, forward bool) map[string]string {
	h := remote.AccessHeaders(info)
	if !h.SharedFields() {
		return info.TransStrInfo()
	}
	var values map[string]string
	h.RangeString(func(k, v string) bool {
		if forward && !strings.HasPrefix(k, metainfo.PrefixTransient) && !strings.HasPrefix(k, metainfo.PrefixPersistent) {
			return true
		}
		if values == nil {
			values = make(map[string]string)
		}
		values[k] = v
		return true
	})
	return values
}
