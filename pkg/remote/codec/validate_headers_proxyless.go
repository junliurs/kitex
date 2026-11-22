//go:build proxyless

package codec

import "github.com/cloudwego/kitex/pkg/remote"

func setValidatorString(msg remote.Message, key, value string) {
	remote.AccessHeaders(msg.TransInfo()).SetString(key, value)
}

func validatorString(msg remote.Message, key string) (string, bool) {
	return remote.AccessHeaders(msg.TransInfo()).String(key), true
}
