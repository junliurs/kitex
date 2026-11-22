//go:build !proxyless

package remote

func legacyInt(info TransInfo) map[uint16]string {
	if info == nil {
		return nil
	}
	return info.TransIntInfo()
}

func legacyStr(info TransInfo) map[string]string {
	if info == nil {
		return nil
	}
	return info.TransStrInfo()
}

func legacyPutInt(info TransInfo, values map[uint16]string) {
	if info != nil {
		info.PutTransIntInfo(values)
	}
}

func legacyPutStr(info TransInfo, values map[string]string) {
	if info != nil {
		info.PutTransStrInfo(values)
	}
}
