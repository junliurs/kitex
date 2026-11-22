//go:build proxyless

package netpollmux

import "github.com/cloudwego/kitex/pkg/remote"

func setMuxString(msg remote.Message, key, value string) {
	remote.AccessHeaders(msg.TransInfo()).SetString(key, value)
}

func muxString(msg remote.Message, key string) string {
	return remote.AccessHeaders(msg.TransInfo()).String(key)
}
