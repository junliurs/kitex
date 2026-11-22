//go:build !proxyless

package netpollmux

import "github.com/cloudwego/kitex/pkg/remote"

func setMuxString(msg remote.Message, key, value string) {
	msg.TransInfo().TransStrInfo()[key] = value
}

func muxString(msg remote.Message, key string) string {
	return msg.TransInfo().TransStrInfo()[key]
}
