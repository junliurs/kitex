//go:build !proxyless

package transmeta

import "github.com/cloudwego/kitex/pkg/remote"

func writeClientIntHeadersTo(msg remote.Message) {
	headers := remote.AccessHeaders(msg.TransInfo())
	if headers.SharedFields() {
		writeClientIntHeaders(msg, headers.SetInt)
		return
	}
	hd := make(map[uint16]string, 5)
	writeClientIntHeaders(msg, func(k uint16, v string) { hd[k] = v })
	msg.TransInfo().PutTransIntInfo(hd)
}
