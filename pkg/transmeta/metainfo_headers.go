package transmeta

import (
	"github.com/bytedance/gopkg/cloud/metainfo"

	"github.com/cloudwego/kitex/pkg/remote"
)

var forwardMetaPrefixes = []string{metainfo.PrefixTransient, metainfo.PrefixPersistent}

func mergeMetaString(msg remote.Message, kvs map[string]string) {
	h := remote.Headers(msg)
	if h.SharedFields() {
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
	if forward {
		// Only forward metainfo keys reach the business context; other header
		// values are inspected before any string is cloned.
		h.RangeStringPrefix(forwardMetaPrefixes, func(k, v string) bool {
			if values == nil {
				values = make(map[string]string)
			}
			values[k] = v
			return true
		})
		return values
	}
	h.RangeString(func(k, v string) bool {
		if values == nil {
			values = make(map[string]string)
		}
		values[k] = v
		return true
	})
	return values
}
