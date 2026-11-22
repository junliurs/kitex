//go:build !proxyless

package codec

import "github.com/cloudwego/kitex/pkg/remote"

func setValidatorString(msg remote.Message, key, value string) {
	headers := remote.AccessHeaders(msg.TransInfo())
	if headers.SharedFields() {
		headers.SetString(key, value)
		return
	}
	if strInfo := msg.TransInfo().TransStrInfo(); strInfo != nil {
		strInfo[key] = value
	}
}

func validatorString(msg remote.Message, key string) (string, bool) {
	headers := remote.AccessHeaders(msg.TransInfo())
	if headers.SharedFields() {
		return headers.String(key), true
	}
	strInfo := msg.TransInfo().TransStrInfo()
	if strInfo == nil {
		return "", false
	}
	return strInfo[key], true
}
