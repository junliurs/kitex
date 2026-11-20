package remote

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"strings"
	"unsafe"

	"github.com/cloudwego/gopkg/bufiox"
	"github.com/cloudwego/gopkg/protocol/ttheader"
)

// sharedFields is the only primary Header representation. Its POD block is
// read and written by both runtimes. It owns no HeaderEntry strings or maps.
type sharedFields struct {
	block    headerBlock
	response bool
}

func (s *sharedFields) reset() {
	s.block.reset()
}

func (s *sharedFields) sync() {
	b := &s.block
	if len(b.data) >= headerBlockHeadSize && binary.LittleEndian.Uint32(b.data) == headerBlockVersion {
		b.dataEnd = int(binary.LittleEndian.Uint32(b.data[8:]))
		b.count = int(binary.LittleEndian.Uint32(b.data[12:]))
	}
}

func (s *sharedFields) kinds() (uint16, uint16) {
	if s.response {
		return 4, 10
	}
	return 2, 3
}

// empty reports whether no active header entry has been decoded or written yet.
func (s *sharedFields) empty() bool {
	s.sync()
	return s.block.count == 0
}

func (s *sharedFields) entry(i int) []byte {
	end := len(s.block.data) - i*headerBlockEntrySize
	return s.block.data[end-headerBlockEntrySize : end]
}

// span is borrowed until the next grow/reset and must never escape to business code.
func (s *sharedFields) span(p []byte) string {
	offset, size := binary.LittleEndian.Uint32(p), binary.LittleEndian.Uint32(p[4:])
	if size == 0 {
		return ""
	}
	return unsafe.String(&s.block.data[offset], int(size))
}

func (s *sharedFields) find(integer bool, id uint16, key string) []byte {
	if integer && id < headerBlockIntSlots && len(s.block.data) != 0 {
		at := int(binary.LittleEndian.Uint16(s.block.data[headerBlockSlots+2*int(id):]))
		if at != 0 {
			return s.entry(at - 1)
		}
		return nil
	}
	strKind, intKind := s.kinds()
	kind := strKind
	if integer {
		kind = intKind
	}
	if !integer && len(s.block.data) != 0 {
		// Fixed string keys keep a slot in the block head; hit it before the
		// linear scan. The slot table stores the latest entry per key.
		if slot := headerBlockStringSlot(key); slot >= headerBlockIntSlots {
			if at := int(binary.LittleEndian.Uint16(s.block.data[headerBlockSlots+2*slot:])); at == 0 {
				return nil
			} else {
				e := s.entry(at - 1)
				if binary.LittleEndian.Uint16(e) == kind && s.span(e[8:]) == key {
					return e
				}
				return nil
			}
		}
	}
	for i := 0; i < s.block.count; i++ {
		e := s.entry(i)
		if binary.LittleEndian.Uint16(e) == kind &&
			((integer && binary.LittleEndian.Uint16(e[2:]) == id) || (!integer && s.span(e[8:]) == key)) {
			return e
		}
	}
	return nil
}

func (s *sharedFields) value(integer bool, id uint16, key string) (string, bool) {
	s.sync()
	e := s.find(integer, id, key)
	if e == nil || binary.LittleEndian.Uint32(e[4:]) != 0 {
		return "", false
	}
	// A Go caller may retain this string beyond message/block reuse.
	return strings.Clone(s.span(e[16:])), true
}

func (s *sharedFields) set(integer bool, id uint16, key, value string, deleted bool) bool {
	s.sync()
	b := &s.block
	e := s.find(integer, id, key)
	active := e != nil && binary.LittleEndian.Uint32(e[4:]) == 0
	if (deleted && !active) || (!deleted && active && s.span(e[16:]) == value) {
		return true
	}
	if integer {
		if len(value) > 16<<20 {
			return false
		}
	} else if len(key) > 16<<20 || len(value) > 16<<20 {
		return false
	}
	strKind, intKind := s.kinds()
	kind, slot := strKind, -1
	if integer {
		kind = intKind
		if id < headerBlockIntSlots {
			slot = int(id)
		}
	} else {
		slot = headerBlockStringSlot(key)
	}
	op := uint32(0)
	if deleted {
		op, value = 1, ""
	}
	if e == nil {
		if _, ok := b.append(kind, id, op, key, value, slot); !ok {
			return false
		}
		e = s.entry(b.count - 1)
	} else {
		// ensure may relocate the block, so locate the entry again afterwards.
		before := len(b.data)
		if !b.ensure(len(value)) {
			return false
		}
		if len(b.data) != before {
			e = s.find(integer, id, key)
		}
		offset := b.put(value)
		binary.LittleEndian.PutUint32(e[4:], op)
		binary.LittleEndian.PutUint32(e[16:], offset)
		binary.LittleEndian.PutUint32(e[20:], uint32(len(value)))
	}
	if !s.response {
		metadata := uint8(0)
		if integer && int(id) < len(headerMetadataSlot) {
			metadata = headerMetadataSlot[id]
		}
		if !integer && key == ttheader.GDPRToken {
			metadata = 16
		}
		if !integer && key == "RPC_TRANSIT_secondary-acl-token" {
			metadata = 17
		}
		if metadata > 0 && metadata <= headerBlockMetadataFields {
			b.setMetadata(int(metadata-1), binary.LittleEndian.Uint32(e[16:]), len(value))
		}
	}
	b.seal()
	return true
}

// appendNew appends a header without searching for an existing entry. The
// caller must have called sync and must guarantee the key is not already in
// the block; the batch WriteMeta path uses this to avoid the O(H^2) scan.
func (s *sharedFields) appendNew(integer bool, id uint16, key, value string) bool {
	if integer {
		if len(value) > 16<<20 {
			return false
		}
	} else if len(key) > 16<<20 || len(value) > 16<<20 {
		return false
	}
	b := &s.block
	strKind, intKind := s.kinds()
	kind, slot := strKind, -1
	if integer {
		kind = intKind
		if id < headerBlockIntSlots {
			slot = int(id)
		}
	} else {
		slot = headerBlockStringSlot(key)
	}
	if _, ok := b.append(kind, id, 0, key, value, slot); !ok {
		return false
	}
	return true
}

func (ti *transInfo) setShared(integer bool, id uint16, key, value string, deleted bool) bool {	if !ti.shared.set(integer, id, key, value, deleted) {
		return false
	}
	ti.fresh = false
	if (integer && id == 32) || (!integer && key == ttheader.GDPRToken) {
		_, left := ti.shared.value(true, 32, "")
		_, right := ti.shared.value(false, 0, ttheader.GDPRToken)
		if left && right {
			ti.materialize()
		}
	}
	return true
}

// view reinterprets decoder bytes as a string without copying. The result is
// only used inside one set() call, which reads or copies the bytes and never
// retains them; the backing buffer must stay immutable for that duration.
func view(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	return unsafe.String(&b[0], len(b))
}

// SetIntRaw implements ttheader.RawHeaderSink: decoded values reach the shared
// block with one copy and no per-field string allocation.
func (ti *transInfo) SetIntRaw(id uint16, value []byte) {
	if ti.shared != nil {
		if ti.setShared(true, id, "", view(value), false) {
			return
		}
		ti.materialize()
	}
	ti.SetInt(id, string(value))
}

// SetStringRaw implements ttheader.RawHeaderSink.
func (ti *transInfo) SetStringRaw(key, value []byte) {
	if ti.shared != nil {
		if ti.setShared(false, 0, view(key), view(value), false) {
			return
		}
		ti.materialize()
	}
	ti.SetString(string(key), string(value))
}

func (a HeaderAccess) EnableSharedFields(response bool) bool {
	ti, ok := a.info.(*transInfo)
	if !ok {
		return false
	}
	if ti.shared != nil {
		return ti.shared.response == response
	}
	if ti.escaped && ti.fresh && len(ti.intInfo) == 0 && len(ti.strInfo) == 0 {
		ti.intInfo, ti.strInfo, ti.escaped = nil, nil, false
	}
	if ti.primary || ti.escaped || len(ti.intInfo) != 0 || len(ti.strInfo) != 0 {
		return false
	}
	if ti.sharedBuffer == nil {
		ti.sharedBuffer = new(sharedFields)
	}
	ti.shared = ti.sharedBuffer
	ti.shared.response = response
	ti.shared.reset()
	return true
}

func (a HeaderAccess) SharedFields() bool {
	ti, ok := a.info.(*transInfo)
	return ok && ti.shared != nil
}

func (s *sharedFields) encode(ctx context.Context, p ttheader.EncodeParam, out bufiox.Writer) ([]byte, error) {
	s.sync()
	strKind, intKind := s.kinds()
	// Transient descriptors borrow block bytes only for this encoding call.
	// The message retains no pointer-bearing entry array.
	var small [64]ttheader.HeaderEntry
	entries := small[:0]
	if s.block.count > len(small) {
		entries = make([]ttheader.HeaderEntry, 0, s.block.count)
	}
	h := ttheader.HeaderEntries{StringKind: strKind, IntKind: intKind}
	for i := 0; i < s.block.count; i++ {
		e := s.entry(i)
		if binary.LittleEndian.Uint32(e[4:]) != 0 {
			continue
		}
		item := ttheader.HeaderEntry{Kind: binary.LittleEndian.Uint16(e), ID: binary.LittleEndian.Uint16(e[2:]), Key: s.span(e[8:]), Value: s.span(e[16:])}
		if len(item.Value) > math.MaxUint16 {
			return nil, fmt.Errorf("shared header value exceeds TTHeader limit")
		}
		entries = append(entries, item)
		if item.Kind == intKind {
			h.IntCount++
		} else {
			h.StrCount++
			if item.Key == ttheader.GDPRToken {
				h.GDPRIndex = uint32(len(entries))
			}
		}
	}
	h.Entries = entries
	return ttheader.EncodeEntries(ctx, p, h, out)
}
