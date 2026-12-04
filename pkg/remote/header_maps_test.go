package remote

func snapshotHeaderMaps(h HeaderAccess) (map[uint16]string, map[string]string) {
	ints := make(map[uint16]string)
	strs := make(map[string]string)
	h.RangeInt(func(id uint16, v string) bool { ints[id] = v; return true })
	h.RangeString(func(k, v string) bool { strs[k] = v; return true })
	return ints, strs
}
