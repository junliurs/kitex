package remote

import (
	"context"
	"encoding/binary"
	"fmt"
	"testing"

	"github.com/cloudwego/gopkg/bufiox"
	"github.com/cloudwego/gopkg/protocol/ttheader"
)

func TestReviewDualACLWire(t *testing.T) {
	tests := []struct {
		name string
		fill func(*testing.T, *transInfo, HeaderAccess)
	}{
		{"decode", func(t *testing.T, ti *transInfo, h HeaderAccess) {
			wire := primaryTestWire(t, map[uint16]string{32: "integer"}, map[string]string{ttheader.GDPRToken: "string"})
			if _, err := h.DecodeTTHeader(context.Background(), bufiox.NewBytesReader(wire)); err != nil {
				t.Fatal(err)
			}
		}},
		{"add-string", func(t *testing.T, ti *transInfo, h HeaderAccess) {
			h.SetInt(32, "integer")
			h.SetString(ttheader.GDPRToken, "string")
		}},
		{"finish-int-batch", func(t *testing.T, ti *transInfo, h HeaderAccess) {
			h.SetString(ttheader.GDPRToken, "string")
			ti.BeginIntBatch()
			ti.AddIntRaw(32, []byte("integer"))
			ti.EndIntBatch()
		}},
		{"indexed-string", func(t *testing.T, ti *transInfo, h HeaderAccess) {
			h.SetInt(32, "integer")
			for i := 0; i < 40; i++ {
				ti.SetStringRaw([]byte(fmt.Sprintf("extension-%d", i)), []byte("v"))
			}
			if ti.shared.strIndex == nil {
				t.Fatal("string index did not engage")
			}
			ti.SetStringRaw([]byte(ttheader.GDPRToken), []byte("string"))
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			ti := newTransInfo().(*transInfo)
			ti.shared = &sharedFields{}
			h := AccessHeaders(ti)
			tc.fill(t, ti, h)
			if !h.SharedFields() || h.Int(32) != "integer" || h.String(ttheader.GDPRToken) != "string" {
				t.Fatalf("shared=%v int32=%q gdpr=%q", h.SharedFields(), h.Int(32), h.String(ttheader.GDPRToken))
			}
			var out []byte
			w := bufiox.NewBytesWriter(&out)
			size, err := h.EncodeTTHeader(context.Background(), ttheader.EncodeParam{ProtocolID: ttheader.ProtocolIDThriftBinary}, w)
			if err != nil {
				t.Fatal(err)
			}
			if err := w.Flush(); err != nil {
				t.Fatal(err)
			}
			binary.BigEndian.PutUint32(size, uint32(len(out)-4))
			decoded, err := ttheader.Decode(context.Background(), bufiox.NewBytesReader(out))
			if err != nil {
				t.Fatal(err)
			}
			if decoded.IntInfo[32] != "integer" || decoded.StrInfo[ttheader.GDPRToken] != "string" {
				t.Fatal("wire round trip lost distinct values")
			}
		})
	}
}
