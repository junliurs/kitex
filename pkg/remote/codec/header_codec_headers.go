package codec

import "github.com/cloudwego/kitex/pkg/remote"

func decodeMeshHeaderStrings(msg remote.Message, headerInfo []byte) error {
	idx := 0
	if h := remote.Headers(msg); h.SharedFields() {
		_, err := readStrKVInfoSink(&idx, headerInfo, h.SetString)
		return err
	}
	mapInfo := msg.TransInfo().TransStrInfo()
	_, err := readStrKVInfo(&idx, headerInfo, mapInfo)
	return err
}
