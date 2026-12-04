/*
 * Copyright 2024 CloudWeGo Authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package thrift

import (
	"bytes"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/cloudwego/gopkg/protocol/thrift"

	"github.com/cloudwego/kitex/pkg/remote"
)

// sizeFastMsg writes exactly n deterministic payload bytes. It mimics the
// generated FastCodec contract: BLength equals the FastWriteNocopy output.
type sizeFastMsg struct {
	n int
}

func (m *sizeFastMsg) BLength() int { return m.n }

func (m *sizeFastMsg) FastWriteNocopy(buf []byte, _ thrift.NocopyWriter) int {
	for i := 0; i < m.n; i++ {
		buf[i] = byte(i)
	}
	return m.n
}

func (m *sizeFastMsg) FastRead([]byte) (int, error) { return 0, nil }

// ackWriter is a minimal slice-backed bufiox.Writer that also implements the
// NocopyWrite surface. MallocAck truncates the committed length, which is what
// the direct response path relies on to discard an oversized reservation. The
// scratch path always mallocs the exact used size, so its ack is a no-op.
type ackWriter struct {
	buf []byte
	wl  int
}

func newAckWriter() *ackWriter { return &ackWriter{buf: make([]byte, 0, 4096)} }

func (w *ackWriter) Malloc(n int) ([]byte, error) {
	if n < 0 {
		return nil, fmt.Errorf("negative malloc %d", n)
	}
	if w.wl+n > len(w.buf) {
		nb := make([]byte, w.wl+n)
		copy(nb, w.buf[:w.wl])
		w.buf = nb
	}
	b := w.buf[w.wl : w.wl+n]
	w.wl += n
	return b, nil
}

func (w *ackWriter) WriteBinary(bs []byte) (int, error) {
	b, err := w.Malloc(len(bs))
	if err != nil {
		return 0, err
	}
	copy(b, bs)
	return len(bs), nil
}

func (w *ackWriter) WrittenLen() int { return w.wl }
func (w *ackWriter) Flush() error    { return nil }

func (w *ackWriter) MallocAck(n int) error {
	if n < 0 || n > w.wl {
		return fmt.Errorf("bad ack %d (written %d)", n, w.wl)
	}
	w.wl = n
	return nil
}

func (w *ackWriter) WriteDirect(buf []byte, _ int) error {
	_, err := w.WriteBinary(buf)
	return err
}

func (w *ackWriter) Bytes() []byte { return w.buf[:w.wl] }

var _ remote.NocopyWrite = (*ackWriter)(nil)

func marshalFastMsg(t *testing.T, msg *sizeFastMsg) []byte {
	t.Helper()
	w := newAckWriter()
	if err := fastMarshal(w, "size", remote.Reply, 7, msg); err != nil {
		t.Fatalf("fastMarshal: %v", err)
	}
	return append([]byte(nil), w.Bytes()...)
}

// enableFastMarshalEstimate turns the opt-in estimate path on for one test and
// restores the package default afterwards.
func enableFastMarshalEstimate(t *testing.T) {
	t.Helper()
	// Run the once guard first so it does not overwrite the forced value.
	fastMarshalEstimateOn()
	fastMarshalEstimateEnabled = true
	t.Cleanup(func() { fastMarshalEstimateEnabled = false })
}

func resetFastMarshalHints() {
	fastMarshalHints = sync.Map{}
	atomic.StoreInt64(&fastMarshalHits, 0)
	atomic.StoreInt64(&fastMarshalFallbacks, 0)
	atomic.StoreInt64(&fastMarshalRetries, 0)
}

func TestFastMarshalEstimateMatchesExact(t *testing.T) {
	enableFastMarshalEstimate(t)
	resetFastMarshalHints()
	// first call per type takes the exact BLength path and seeds the hint
	exact := marshalFastMsg(t, &sizeFastMsg{n: 100})
	if got := marshalFastMsg(t, &sizeFastMsg{n: 100}); !bytes.Equal(exact, got) {
		t.Fatalf("estimate path differs for stable size: exact %d bytes, estimate %d bytes", len(exact), len(got))
	}
	if atomic.LoadInt64(&fastMarshalHits) == 0 {
		t.Fatalf("estimate path was not used")
	}
}

func TestFastMarshalEstimateGrowsAndShrinks(t *testing.T) {
	enableFastMarshalEstimate(t)
	resetFastMarshalHints()
	sizes := []int{100, 100, 400, 2000, 2000, 64, 300000}
	for _, n := range sizes {
		want := marshalFastMsg(t, &sizeFastMsg{n: n})
		got := marshalFastMsg(t, &sizeFastMsg{n: n})
		if !bytes.Equal(want, got) {
			t.Fatalf("size %d: estimate path differs (%d vs %d bytes)", n, len(want), len(got))
		}
	}
	if atomic.LoadInt64(&fastMarshalRetries) == 0 {
		t.Fatalf("expected at least one retry after growth")
	}
}

func TestFastMarshalEstimateFallsBack(t *testing.T) {
	enableFastMarshalEstimate(t)
	resetFastMarshalHints()
	// seed a tiny hint, then ask for a payload far beyond three doublings
	seed := marshalFastMsg(t, &sizeFastMsg{n: 16})
	big := marshalFastMsg(t, &sizeFastMsg{n: 1 << 20})
	if len(big) <= len(seed) {
		t.Fatalf("fallback produced %d bytes, want > %d", len(big), len(seed))
	}
	if atomic.LoadInt64(&fastMarshalFallbacks) == 0 {
		t.Fatalf("expected an exact-path fallback")
	}
}
