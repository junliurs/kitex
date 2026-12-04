package netpollmux

import "github.com/cloudwego/kitex/pkg/remote"

func setMuxString(msg remote.Message, key, value string) {
	remote.Headers(msg).SetString(key, value)
}

func muxString(msg remote.Message, key string) string {
	return remote.Headers(msg).String(key)
}
