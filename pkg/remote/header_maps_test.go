package remote

func materializedMaps(h HeaderAccess) (map[uint16]string, map[string]string) {
	if ti, ok := h.info.(*transInfo); ok {
		ti.materialize()
		return ti.intInfo, ti.strInfo
	}
	return legacyInt(h.info), legacyStr(h.info)
}
