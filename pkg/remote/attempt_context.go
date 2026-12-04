package remote

import (
	"context"
	"net"
	"sync"
	"time"

	"github.com/cloudwego/kitex/internal"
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

	// cancelHook wakes a blocking transport read when the attempt is canceled.
	// It is set only after the connection exists and cleared before the
	// attempt is recycled, so a successful call never closes a reused conn.
	cancelHook func()
	cancelConn net.Conn
	// hookMu serializes hook execution with ClearCancelHook. A clear waits for
	// an in-flight hook, so the connection cannot be closed after it returns to
	// the pool.
	hookMu sync.Mutex
	// parentStop stops the parent cancellation watch installed when the
	// attempt starts waiting on Done or registers a cancel hook.
	parentStop func() bool
	// hookActive is true while the cancel hook is executing. ClearCancelHook
	// waits for it before the connection returns to the pool.
	hookActive bool
}

// NewAttemptContext wraps the parent context for one attempt. timeout of 0
// means no local deadline beyond the parent's. Parent cancellation is
// propagated from creation, so a blocking ClientPrepare can observe it.
func NewAttemptContext(ctx context.Context, call *UnaryCall, timeout time.Duration) *AttemptContext {
	a := &AttemptContext{Context: ctx, call: call}
	if call != nil {
		call.Attempt = a
	}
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
	parentDL, parentHasDL := a.Context.Deadline()
	// When the parent already has the earlier deadline, Done() can return the
	// parent channel directly: no per-attempt timer or watch is needed. A
	// parent without a deadline can only be canceled actively, so it needs the
	// watch and an own channel.
	needOwn := !parentHasDL || a.dl.IsZero() || (!parentDL.IsZero() && a.dl.Before(parentDL))
	if needOwn && a.ch == nil {
		a.ch = make(chan struct{})
	}
	if !parentHasDL && a.Context.Done() != nil && a.parentStop == nil {
		a.parentStop = context.AfterFunc(a.Context, func() { a.Cancel(a.Context.Err()) })
	}
	a.mu.Unlock()
}

// Done implements context.Context. Before Init it returns the parent's Done
// channel, so a blocking prepare sees caller cancellation without allocating
// an attempt channel.
func (a *AttemptContext) Done() <-chan struct{} {
	a.mu.Lock()
	ch := a.ch
	a.mu.Unlock()
	if ch != nil {
		return ch
	}
	return a.Context.Done()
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

// SetCancelHook registers a function that wakes a blocking transport read.
// It runs at most once. If the attempt was already canceled, the hook runs
// immediately so a cancel between connection setup and registration is not
// lost.
func (a *AttemptContext) SetCancelHook(fn func()) {
	a.mu.Lock()
	if a.err != nil {
		a.mu.Unlock()
		a.runHook(fn)
		return
	}
	a.cancelHook = fn
	parentDone := a.Context.Done()
	_, parentHasDL := a.Context.Deadline()
	if parentDone != nil && !parentHasDL && a.parentStop == nil {
		a.parentStop = context.AfterFunc(a.Context, func() { a.Cancel(a.Context.Err()) })
	}
	a.mu.Unlock()
	if parentDone != nil {
		select {
		case <-parentDone:
			a.Cancel(a.Context.Err())
		default:
		}
	}
}

// ClearCancelHook removes the hook before the connection returns to the pool.
// It waits for an in-flight hook, so a concurrent cancel cannot close a
// connection that has already been released.
// SetCancelConn registers the connection to close when the attempt is
// canceled. It avoids a per-RPC closure allocation on the hot path.
func (a *AttemptContext) SetCancelConn(conn net.Conn) {
	a.mu.Lock()
	if a.err != nil {
		a.mu.Unlock()
		a.closeConn(conn)
		return
	}
	a.cancelConn = conn
	parentDone := a.Context.Done()
	_, parentHasDL := a.Context.Deadline()
	if parentDone != nil && !parentHasDL && a.parentStop == nil {
		a.parentStop = context.AfterFunc(a.Context, func() { a.Cancel(a.Context.Err()) })
	}
	a.mu.Unlock()
	if parentDone != nil {
		select {
		case <-parentDone:
			a.Cancel(a.Context.Err())
		default:
		}
	}
}

func (a *AttemptContext) closeConn(conn net.Conn) {
	if conn == nil {
		return
	}
	a.mu.Lock()
	a.hookActive = true
	a.mu.Unlock()
	a.hookMu.Lock()
	_ = conn.Close()
	a.hookMu.Unlock()
	a.mu.Lock()
	a.hookActive = false
	a.mu.Unlock()
}

func (a *AttemptContext) ClearCancelHook() {
	a.mu.Lock()
	a.cancelHook = nil
	a.cancelConn = nil
	active := a.hookActive
	a.mu.Unlock()
	if !active {
		return
	}
	a.hookMu.Lock()
	a.hookMu.Unlock()
}

func (a *AttemptContext) runHook(fn func()) {
	if fn == nil {
		return
	}
	a.mu.Lock()
	a.hookActive = true
	a.mu.Unlock()
	a.hookMu.Lock()
	fn()
	a.hookMu.Unlock()
	a.mu.Lock()
	a.hookActive = false
	a.mu.Unlock()
}

// Close stops the parent watch and clears the hook. It is called once the
// attempt has finished.
func (a *AttemptContext) Close() {
	a.ClearCancelHook()
	a.mu.Lock()
	stop := a.parentStop
	a.parentStop = nil
	a.mu.Unlock()
	if stop != nil {
		stop()
	}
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
		hook := a.cancelHook
		conn := a.cancelConn
		a.cancelHook = nil
		a.cancelConn = nil
		if hook != nil || conn != nil {
			a.hookActive = true
		}
		a.mu.Unlock()
		if hook != nil || conn != nil {
			a.hookMu.Lock()
			if hook != nil {
				hook()
			}
			if conn != nil {
				_ = conn.Close()
			}
			a.hookMu.Unlock()
			a.mu.Lock()
			a.hookActive = false
			a.mu.Unlock()
		}
		return
	}
	a.mu.Unlock()
}

// Value implements context.Context: the attempt's UnaryCall first, then the
// parent chain.
func (a *AttemptContext) Value(key any) any {
	if _, ok := key.(internal.UnaryCallKey); ok {
		return a.call
	}
	return a.Context.Value(key)
}
