//go:build proxyless

package codec

import "github.com/cloudwego/kitex/pkg/remote"

func decodeMeshHeaderStrings(msg remote.Message, headerInfo []byte) error {
	headers := remote.AccessHeaders(msg.TransInfo())
	idx := 0
	_, err := readStrKVInfoSink(&idx, headerInfo, headers.SetString)
	return err
}
