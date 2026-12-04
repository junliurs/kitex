package transmeta

import (
	"context"
	"os"

	"github.com/bytedance/gopkg/cloud/metainfo"

	"github.com/cloudwego/kitex/pkg/remote"
)

var forwardMetaPrefixes = []string{metainfo.PrefixTransient, metainfo.PrefixPersistent}

// metainfoPairsEnabled selects the pair-based server metainfo path. Read once
// at init so the same binary can run both paths for a same-load comparison.
var metainfoPairsEnabled = os.Getenv("KITEX_METAINFO_PAIRS") != "0"

// metainfoDirectEnabled builds the node from classified entries in one pass
// over the shared block. On by default; set the variable to 0 for a same-binary comparison.
var metainfoDirectEnabled = os.Getenv("KITEX_METAINFO_DIRECT") != "0"

// metainfoBorrowEnabled keeps the node's key and value strings pointing into
// the shared block. They are valid until the message is recycled; every
// observer must copy what it retains beyond the request. Off by default for a
// same-binary comparison.
var metainfoBorrowEnabled = os.Getenv("KITEX_METAINFO_BORROW") == "1"
var serverMetaContextEnabled = os.Getenv("KITEX_META_CONTEXT") != "0"

// metainfoHeaderPairs collects forward metainfo pairs straight from the header
// block, cloning only matching keys and values.
func metainfoHeaderPairs(h remote.HeaderAccess) []string {
	if !metainfoPairsEnabled {
		return nil
	}
	var small [70]string
	return h.AppendStringPairsPrefixOwned(small[:0], forwardMetaPrefixes)
}

// readMetaInfoDirect builds metainfo from the block's active entries without an
// intermediate pair slice or a second prefix classification. It reports false
// when no entry matched so the caller can keep the general path.
func readMetaInfoDirect(ctx context.Context, h remote.HeaderAccess) (context.Context, bool) {
	var small [64]metainfo.Entry
	var entries []metainfo.Entry
	if metainfoBorrowEnabled {
		entries = h.AppendMetaEntriesBorrowed(small[:0])
	} else {
		entries = h.AppendMetaEntries(small[:0])
	}
	if len(entries) == 0 {
		return ctx, false
	}
	if serverMetaContextEnabled {
		return metainfo.SetServerMetaInfoFromEntries(ctx, entries), true
	}
	return metainfo.WithBackwardValuesToSend(metainfo.SetMetaInfoFromEntries(ctx, entries)), true
}

func mergeMetaString(msg remote.Message, kvs map[string]string) {
	h := remote.Headers(msg)
	if h.SharedFields() {
		h.MergeString(kvs)
	} else {
		msg.TransInfo().PutTransStrInfo(kvs)
	}
}

// mergeMetaStringSnapshot writes the backward values without building an
// intermediate map; each entry goes through the same SetString path.
func mergeMetaStringSnapshot(msg remote.Message, snap *metainfo.BackwardValuesToSendSnapshot) {
	h := remote.Headers(msg)
	if !h.SharedFields() {
		kvs := make(map[string]string, snap.Len())
		snap.Range(func(k, v string) bool { kvs[k] = v; return true })
		msg.TransInfo().PutTransStrInfo(kvs)
		return
	}
	snap.Range(func(k, v string) bool {
		h.SetString(k, v)
		return true
	})
}

func metaStringValues(h remote.HeaderAccess, forward bool) map[string]string {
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
