//go:build proxyless

package remote

import (
	"reflect"
	"testing"
)

var testMetaPrefixes = []string{"RPC_TRANSIT_", "RPC_PERSIST_"}

func TestRangeStringPrefixShared(t *testing.T) {
	ti := newTransInfo().(*transInfo)
	h := enableShared(ti, false)
	h.SetString("plain", "1")
	h.SetString("RPC_TRANSIT_a", "2")
	h.SetString("RPC_PERSIST_b", "3")
	h.SetString("RPC_TRANSIT_UPSTREAM_c", "4")

	var got []string
	h.RangeStringPrefix(testMetaPrefixes, func(k, v string) bool {
		got = append(got, k+"="+v)
		return true
	})
	want := []string{"RPC_TRANSIT_a=2", "RPC_PERSIST_b=3", "RPC_TRANSIT_UPSTREAM_c=4"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("prefix range = %v, want %v", got, want)
	}

	visits := 0
	h.RangeStringPrefix(testMetaPrefixes, func(string, string) bool {
		visits++
		return false
	})
	if visits != 1 {
		t.Fatalf("early stop visited %d entries", visits)
	}
}

func TestRangeStringPrefixMap(t *testing.T) {
	ti := &transInfo{strInfo: map[string]string{
		"plain":                  "1",
		"RPC_TRANSIT_a":          "2",
		"RPC_PERSIST_b":          "3",
		"RPC_TRANSIT_UPSTREAM_c": "4",
		"RPC_BACKWARD_ignored":   "5",
	}}
	got := map[string]string{}
	AccessHeaders(ti).RangeStringPrefix(testMetaPrefixes, func(k, v string) bool {
		got[k] = v
		return true
	})
	want := map[string]string{"RPC_TRANSIT_a": "2", "RPC_PERSIST_b": "3", "RPC_TRANSIT_UPSTREAM_c": "4"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("prefix range = %v, want %v", got, want)
	}
}
