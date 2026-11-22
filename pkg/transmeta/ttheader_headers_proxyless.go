//go:build proxyless

package transmeta

import "github.com/cloudwego/kitex/pkg/remote"

func writeClientIntHeadersTo(msg remote.Message) {
	writeClientIntHeaders(msg, remote.AccessHeaders(msg.TransInfo()).SetInt)
}
