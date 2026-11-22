//go:build proxyless

package remote

func legacyInt(info TransInfo) map[uint16]string { return nil }

func legacyStr(info TransInfo) map[string]string { return nil }

func legacyPutInt(info TransInfo, values map[uint16]string) {}

func legacyPutStr(info TransInfo, values map[string]string) {}
