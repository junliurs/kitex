package remote

import (
	"context"
	"fmt"
	"testing"

	"github.com/cloudwego/gopkg/bufiox"
	"github.com/cloudwego/gopkg/protocol/ttheader"
)

func TestSharedFieldsDecodeLargeHeaderIndex(t *testing.T) {
	ti := newTransInfo().(*transInfo)
	h := enableShared(ti, false)
	strs := map[string]string{}
	for i := 0; i < 128; i++ {
		strs[fmt.Sprintf("bench-extra-%03d", i)] = fmt.Sprintf("value-%03d-%s", i, "xxxxxxxxxxxxxxxx")
	}
	strs["RPC_TRANSIT_tk"] = "tv"
	wire := primaryTestWire(t, map[uint16]string{3: "caller"}, strs)
	if _, err := h.DecodeTTHeader(context.Background(), bufiox.NewBytesReader(wire)); err != nil {
		t.Fatal(err)
	}
	if ti.shared == nil || ti.shared.strIndex != nil {
		t.Fatal("decode index must not outlive the decode")
	}
	for key, want := range strs {
		if got := h.String(key); got != want {
			t.Fatalf("%s = %q, want %q", key, got, want)
		}
	}
	if got := h.Int(3); got != "caller" {
		t.Fatalf("int header = %q", got)
	}
}

func TestSharedFieldsIndexLastWinsAndGrowth(t *testing.T) {
	ti := newTransInfo().(*transInfo)
	h := enableShared(ti, false)
	for i := 0; i < headerStrIndexThreshold-1; i++ {
		ti.SetStringRaw([]byte(fmt.Sprintf("early-%03d", i)), []byte("v"))
	}
	if ti.shared.strIndex != nil {
		t.Fatal("index started below threshold")
	}
	// The next entry crosses the threshold and activates the index.
	ti.SetStringRaw([]byte("early-last"), []byte("v"))
	if ti.shared.strIndex == nil {
		t.Fatal("index not started at threshold")
	}
	// A key written before activation must be found and updated in place.
	ti.SetStringRaw([]byte("early-000"), []byte("updated"))
	if got := h.String("early-000"); got != "updated" {
		t.Fatalf("pre-index key = %q", got)
	}
	// Duplicate keys keep last-wins without appending a second entry.
	ti.SetStringRaw([]byte("dup"), []byte("first"))
	ti.SetStringRaw([]byte("dup"), []byte("second"))
	if got := h.String("dup"); got != "second" {
		t.Fatalf("dup = %q", got)
	}
	// Force block growth while the index is live.
	big := make([]byte, 512)
	for i := range big {
		big[i] = 'z'
	}
	for i := 0; i < 64; i++ {
		ti.SetStringRaw([]byte(fmt.Sprintf("grow-%03d", i)), big)
	}
	for i := 0; i < 64; i++ {
		key := fmt.Sprintf("grow-%03d", i)
		if got := h.String(key); got != string(big) {
			t.Fatalf("%s after growth = %d bytes", key, len(got))
		}
	}
	if got := h.String("dup"); got != "second" {
		t.Fatalf("dup after growth = %q", got)
	}
	count := 0
	h.RangeString(func(string, string) bool { count++; return true })
	if count != headerStrIndexThreshold+1+64 {
		t.Fatalf("string entries = %d", count)
	}
}

func TestSharedFieldsIndexMaterializesOnGDPR(t *testing.T) {
	ti := newTransInfo().(*transInfo)
	h := enableShared(ti, false)
	h.SetInt(32, "id32")
	for i := 0; i < headerStrIndexThreshold; i++ {
		ti.SetStringRaw([]byte(fmt.Sprintf("k-%03d", i)), []byte("v"))
	}
	if ti.shared == nil || ti.shared.strIndex == nil {
		t.Fatal("index not started")
	}
	ti.SetStringRaw([]byte(ttheader.GDPRToken), []byte("token"))
	if ti.shared != nil {
		t.Fatal("GDPR with id32 must materialize")
	}
	ints, strs := materializedMaps(h)
	if ints[32] != "id32" || strs[ttheader.GDPRToken] != "token" {
		t.Fatalf("materialized maps: %v %v", ints, strs)
	}
}
