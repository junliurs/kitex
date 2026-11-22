//go:build proxyless

package transmeta

import (
	"strings"

	"github.com/bytedance/gopkg/cloud/metainfo"

	"github.com/cloudwego/kitex/pkg/remote"
)

func mergeMetaString(msg remote.Message, kvs map[string]string) {
	remote.AccessHeaders(msg.TransInfo()).MergeString(kvs)
}

func metaStringValues(info remote.TransInfo, forward bool) map[string]string {
	var values map[string]string
	remote.AccessHeaders(info).RangeString(func(k, v string) bool {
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
