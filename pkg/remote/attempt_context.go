package remote

import (
	"context"
	"sync"
	"time"
)

// AttemptContext is the single context carried through one RPC attempt. It
// replaces the per-RPC wrapper chain (UnaryCall valueCtx, retryContext,
// timeoutContext): the deadline, cancellation state and the hot keys live in
// this struct, and unknown keys fall through to the parent context. Callers
// keep the RPCInfo layer outside of it.
type AttemptContext struct {
	context.Context

	call *UnaryCall

	dl  time.Time
	ch  chan struct{}
	mu  sync.Mutex
	err error
}

// skipNetpollReadTimeoutKey marks an attempt whose deadline already bounds the
// response wait. The client transport can then skip the redundant netpoll read
// timer, which would otherwise create and arm a second timer for the same RPC.
type skipNetpollReadTimeoutKey struct{}

// SkipNetpollReadTimeoutKey is the context key queried by the client transport.
var SkipNetpollReadTimeoutKey = skipNetpollReadTimeoutKey{}

// NewAttemptContext wraps the parent context for one attempt. timeout of 0
// means no local deadline beyond the parent's.
func NewAttemptContext(ctx context.Context, call *UnaryCall, timeout time.Duration) *AttemptContext {
	a := &AttemptContext{Context: ctx, call: call}
	if deadline, ok := ctx.Deadline(); ok {
		a.dl = deadline
	}
	if timeout != 0 {
		dl := time.Now().Add(timeout)
		if a.dl.IsZero() || dl.Before(a.dl) {
			a.dl = dl
		}
	}
	return a
}

// SetDeadline arms or extends the attempt deadline before the IO phase runs.
func (a *AttemptContext) SetDeadline(timeout time.Duration) {
	dl := time.Now().Add(timeout)
	if a.dl.IsZero() || dl.Before(a.dl) {
		a.dl = dl
	}
}

// Deadline implements context.Context.
func (a *AttemptContext) Deadline() (time.Time, bool) { return a.dl, !a.dl.IsZero() }

// Init creates the cancellation channel before a caller relies on Done. The
// worker path does not need it, so NewAttemptContext leaves it nil and avoids
// one allocation per RPC.
func (a *AttemptContext) Init() {
	a.mu.Lock()
	if a.ch == nil {
		a.ch = make(chan struct{})
	}
	a.mu.Unlock()
}

// Done implements context.Context. It is nil until Init or Cancel is called.
func (a *AttemptContext) Done() <-chan struct{} {
	a.mu.Lock()
	ch := a.ch
	a.mu.Unlock()
	return ch
}

// Err implements context.Context: the attempt's own cancellation first, then
// the parent's.
func (a *AttemptContext) Err() error {
	a.mu.Lock()
	err := a.err
	a.mu.Unlock()
	if err != nil {
		return err
	}
	return a.Context.Err()
}

// Cancel finalizes the attempt with err; later calls are ignored.
func (a *AttemptContext) Cancel(err error) {
	a.mu.Lock()
	if err != nil && a.err == nil {
		if a.ch == nil {
			a.ch = make(chan struct{})
		}
		a.err = err
		close(a.ch)
	}
	a.mu.Unlock()
}

// Value implements context.Context: the attempt's UnaryCall first, then the
// parent chain.
func (a *AttemptContext) Value(key any) any {
	if key == SkipNetpollReadTimeoutKey {
		if !a.dl.IsZero() {
			return true
		}
		return nil
	}
	if a.call != nil {
		if _, ok := key.(unaryCallKey); ok {
			return a.call
		}
	}
	return a.Context.Value(key)
}
