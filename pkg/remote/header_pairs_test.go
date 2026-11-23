//go:build proxyless

package remote

import (
	"reflect"
	"testing"
)

func TestAppendStringPairsOwnedShared(t *testing.T) {
	ti := newTransInfo().(*transInfo)
	h := enableShared(ti, false)
	h.SetString("RPC_TRANSIT_a", "2")
	h.SetInt(3, "caller")
	h.SetString("plain", "1")

	pairs := h.AppendStringPairsOwned(nil)
	want := []string{"RPC_TRANSIT_a", "2", "plain", "1"}
	if !reflect.DeepEqual(pairs, want) {
		t.Fatalf("pairs = %v, want %v", pairs, want)
	}
	// The collected strings must survive an in-place block update.
	h.SetString("RPC_TRANSIT_a", "changed")
	if pairs[1] != "2" {
		t.Fatalf("collected value aliased the block: %q", pairs[1])
	}
	ti.zero()
	if pairs[0] != "RPC_TRANSIT_a" || pairs[1] != "2" || pairs[2] != "plain" {
		t.Fatalf("collected pairs changed after recycle: %v", pairs)
	}
}

func TestAppendStringPairsOwnedMap(t *testing.T) {
	ti := &transInfo{strInfo: map[string]string{"a": "1", "b": "2"}}
	pairs := AccessHeaders(ti).AppendStringPairsOwned(nil)
	got := map[string]string{}
	for i := 0; i < len(pairs); i += 2 {
		got[pairs[i]] = pairs[i+1]
	}
	want := map[string]string{"a": "1", "b": "2"}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("pairs = %v, want %v", got, want)
	}
}
