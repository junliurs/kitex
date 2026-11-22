//go:build !proxyless

package codec

import "github.com/cloudwego/kitex/pkg/remote"

func decodeMeshHeaderStrings(msg remote.Message, headerInfo []byte) error {
	mapInfo := msg.TransInfo().TransStrInfo()
	idx := 0
	_, err := readStrKVInfo(&idx, headerInfo, mapInfo)
	return err
}
