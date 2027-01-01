package remote

import (
	"bytes"
	"context"
	"encoding/binary"
	"strings"
	"testing"

	"github.com/bytedance/gopkg/cloud/metainfo"
	"github.com/cloudwego/gopkg/protocol/ttheader"
)

func TestAppendForwardSnapshotRawTransientAndPersistent(t *testing.T) {
	ctx, sink, ok := metainfo.PrepareServerMeta(context.Background(), 2, 0, 0)
	if !ok {
		t.Fatal("PrepareServerMeta failed")
	}
	sink.SetPersistent(0, "alpha", "1")
	sink.SetPersistent(1, "SERVICE_LEVEL", "2")
	sink.MarkPersistentDeduped()
	ctx = metainfo.WithValues(ctx,
		"traceparent", "00-111-222-01",
		"gdpr-token", "gtok",
		"secondary-acl-token", "stok",
		"EGRESS_SENT_TS", "12345",
	)
	_, snap := metainfo.SnapshotForward(ctx)
	rawP, rawT := snap.RawForward()
	if len(rawP) != 2 || len(rawT) != 4 {
		t.Fatalf("expected rawP=2 rawT=4, got %d/%d", len(rawP), len(rawT))
	}

	ti := &transInfo{sharedBuffer: new(sharedFields)}
	ti.shared = ti.sharedBuffer
	arena := make([]byte, 8192)
	h := AccessHeaders(ti)
	if !h.BindArenaRequestBlock(arena) {
		t.Fatal("BindArenaRequestBlock failed")
	}
	h.SetString("x", "1")
	if !h.AppendForwardSnapshot(snap) {
		t.Fatal("AppendForwardSnapshot failed")
	}
	if v, ok := h.StringValueBorrowed(metainfo.PrefixTransient + "traceparent"); !ok || v != "00-111-222-01" {
		t.Fatalf("traceparent = (%q, %v)", v, ok)
	}
	if v, ok := h.StringValueBorrowed(metainfo.PrefixTransient + "gdpr-token"); !ok || v != "gtok" {
		t.Fatalf("gdpr-token = (%q, %v)", v, ok)
	}
	if v, ok := h.StringValueBorrowed(metainfo.PrefixTransient + "secondary-acl-token"); !ok || v != "stok" {
		t.Fatalf("secondary-acl-token = (%q, %v)", v, ok)
	}
	if v, ok := h.StringValueBorrowed(metainfo.PrefixTransient + "EGRESS_SENT_TS"); !ok || v != "12345" {
		t.Fatalf("EGRESS_SENT_TS = (%q, %v)", v, ok)
	}
	if v, ok := h.StringValueBorrowed(metainfo.PrefixPersistent + "alpha"); !ok || v != "1" {
		t.Fatalf("alpha = (%q, %v)", v, ok)
	}
	if v, ok := h.StringValueBorrowed(metainfo.PrefixPersistent + "SERVICE_LEVEL"); !ok || v != "2" {
		t.Fatalf("SERVICE_LEVEL = (%q, %v)", v, ok)
	}
	data, inArena := h.SealArenaRequestBlock()
	if !inArena || len(data) != headerBlockArenaCompactSize {
		t.Fatalf("expected compact %dB arena block, got inArena=%v len=%d", headerBlockArenaCompactSize, inArena, len(data))
	}
	// Verify metadata fields 15 (gdpr-token) and 16 (secondary-acl-token) are populated.
	gdprOff := binary.LittleEndian.Uint32(data[headerBlockMetadata+8*15:])
	gdprLen := binary.LittleEndian.Uint32(data[headerBlockMetadata+8*15+4:])
	if string(data[gdprOff:gdprOff+gdprLen]) != "gtok" {
		t.Fatalf("metadata[15] = %q, want gtok", string(data[gdprOff:gdprOff+gdprLen]))
	}
	secOff := binary.LittleEndian.Uint32(data[headerBlockMetadata+8*16:])
	secLen := binary.LittleEndian.Uint32(data[headerBlockMetadata+8*16+4:])
	if string(data[secOff:secOff+secLen]) != "stok" {
		t.Fatalf("metadata[16] = %q, want stok", string(data[secOff:secOff+secLen]))
	}
	// Conflict check must detect overlapping transient key and leave block unchanged.
	before := append([]byte(nil), ti.shared.block.data...)
	if h.AppendForwardSnapshot(snap) || !bytes.Equal(before, ti.shared.block.data) {
		t.Fatal("expected conflict on duplicate transient key")
	}
	if allocs := testing.AllocsPerRun(50, func() {
		if !h.BindArenaRequestBlock(arena) || !h.AppendForwardSnapshot(snap) {
			t.Fatal("rebind/append failed")
		}
	}); allocs != 0 {
		t.Fatalf("AppendForwardSnapshot rawT+rawP allocs = %.2f, want 0", allocs)
	}
	if len(snap.RawTransient()) != 4 {
		t.Fatal("AppendForwardSnapshot prematurely materialized Entries()")
	}
}

func TestHeaderBlockTransitSlotParity(t *testing.T) {
	for _, s := range []string{"gdpr-token", "EGRESS_SENT_TS", "secondary-acl-token", "traceparent", ""} {
		got, _ := headerBlockTransitSlot(s)
		want := headerBlockStringSlot(metainfo.PrefixTransient + s)
		if got != want {
			t.Fatalf("headerBlockTransitSlot(%q) = %d, want %d", s, got, want)
		}
	}
}

func TestBindArenaRequestBlockCompactAndExpand(t *testing.T) {
	ti := newTransInfo().(*transInfo)
	h := enableShared(ti, false)
	inlineBuf := make([]byte, 8192)
	var slabs [][]byte
	growCalls := 0
	growFn := func(minCap int, copyInto func(dst []byte)) []byte {
		growCalls++
		size := 16384
		for size < minCap {
			size *= 2
		}
		dst := make([]byte, size)
		copyInto(dst)
		slabs = append(slabs, dst)
		return dst
	}

	// 1. Small headers stay inside compact 2048 B window.
	if !h.BindArenaRequestBlockWithGrow(inlineBuf, growFn) {
		t.Fatal("bind failed")
	}
	h.SetInt(3, "caller-svc")
	h.SetString(ttheader.GDPRToken, "tok-1")
	data, inArena := h.SealArenaRequestBlock()
	if !inArena || growCalls != 0 || len(data) != headerBlockArenaCompactSize || &data[0] != &inlineBuf[0] {
		t.Fatalf("compact seal: inArena=%v grow=%d len=%d", inArena, growCalls, len(data))
	}
	if binary.LittleEndian.Uint32(data[4:]) != headerBlockArenaCompactSize {
		t.Fatalf("compact capacity header = %d, want %d", binary.LittleEndian.Uint32(data[4:]), headerBlockArenaCompactSize)
	}

	// 2. When remaining space < 1536 B headroom, SealArenaRequestBlock expands to full 8192 B.
	if !h.BindArenaRequestBlockWithGrow(inlineBuf, growFn) {
		t.Fatal("rebind failed")
	}
	h.SetInt(3, "caller-headroom")
	h.SetString("x-fill", strings.Repeat("h", 2400))
	data, inArena = h.SealArenaRequestBlock()
	if !inArena || growCalls != 0 || len(data) != 8192 || &data[0] != &inlineBuf[0] {
		t.Fatalf("headroom expand: inArena=%v grow=%d len=%d", inArena, growCalls, len(data))
	}
	if h.Int(3) != "caller-headroom" || len(h.String("x-fill")) != 2400 {
		t.Fatal("headers corrupted after headroom expansion")
	}

	// 3. Overflow past 4096 B expands in-place to 8192 B without calling growFn.
	if !h.BindArenaRequestBlockWithGrow(inlineBuf, growFn) {
		t.Fatal("rebind 3 failed")
	}
	h.SetInt(3, "caller-8k")
	h.SetString("x-big", strings.Repeat("b", 5000))
	if growCalls != 0 {
		t.Fatalf("expected 0 grow calls inside 8K inlineBuf, got %d", growCalls)
	}
	data, inArena = h.SealArenaRequestBlock()
	if !inArena || len(data) != 8192 || h.Int(3) != "caller-8k" || len(h.String("x-big")) != 5000 {
		t.Fatalf("8K expand failed: inArena=%v len=%d", inArena, len(data))
	}

	// 4. Overflow past 8192 B directly from compact 4096 B invokes externalGrow.
	if !h.BindArenaRequestBlockWithGrow(inlineBuf, growFn) {
		t.Fatal("rebind 4 failed")
	}
	h.SetInt(3, "caller-16k")
	h.SetString("x-huge", strings.Repeat("z", 10000))
	if growCalls != 1 || len(slabs) != 1 {
		t.Fatalf("expected 1 externalGrow call, got %d", growCalls)
	}
	data, inArena = h.SealArenaRequestBlock()
	if !inArena || len(data) < 16384 || h.Int(3) != "caller-16k" || len(h.String("x-huge")) != 10000 {
		t.Fatalf("16K externalGrow from compact failed: inArena=%v len=%d", inArena, len(data))
	}

	// 5. Failed oversized grow must preserve arenaFull.
	if !h.BindArenaRequestBlockWithGrow(inlineBuf, growFn) {
		t.Fatal("rebind 5 failed")
	}
	if ti.shared.block.grow(headerBlockMaxSize) {
		t.Fatal("expected oversized grow to fail")
	}
	if len(ti.shared.block.arenaFull) != len(inlineBuf) {
		t.Fatalf("arenaFull lost after failed oversized grow: len=%d", len(ti.shared.block.arenaFull))
	}
}
