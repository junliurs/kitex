/*
 * Copyright 2021 CloudWeGo Authors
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

package bound

import (
	"context"
	"fmt"
	"net"
	"reflect"

	"github.com/cloudwego/kitex/pkg/kerrors"
	"github.com/cloudwego/kitex/pkg/limiter"
	"github.com/cloudwego/kitex/pkg/remote"
)

// NewServerLimiterHandler creates a new server limiter handler.
func NewServerLimiterHandler(conLimit limiter.ConcurrencyLimiter, qpsLimit limiter.RateLimiter, reporter limiter.LimitReporter, qpsLimitPostDecode bool) remote.InboundHandler {
	return &serverLimiterHandler{conLimit, qpsLimit, reporter, qpsLimitPostDecode}
}

type serverLimiterHandler struct {
	connLimit          limiter.ConcurrencyLimiter
	qpsLimit           limiter.RateLimiter
	reporter           limiter.LimitReporter
	qpsLimitPostDecode bool
}

// AcquireQPS acquires one request permit and reports overload. It is exported
// through method set for transports that bypass TransPipeline (in-process rings).
func (l *serverLimiterHandler) AcquireQPS(ctx context.Context) error {
	if l.qpsLimit.Acquire(ctx) {
		return nil
	}
	if l.reporter != nil {
		l.reporter.QPSOverloadReport()
	}
	return kerrors.ErrQPSOverLimit
}

// QPSPostDecode reports whether the QPS limiter should run after request decode.
func (l *serverLimiterHandler) QPSPostDecode() bool { return l.qpsLimitPostDecode }

// AcquireConn acquires one connection permit and reports overload.
func (l *serverLimiterHandler) AcquireConn(ctx context.Context) error {
	if l.connLimit.Acquire(ctx) {
		return nil
	}
	if l.reporter != nil {
		l.reporter.ConnOverloadReport()
	}
	return kerrors.ErrConnOverLimit
}

// ReleaseConn releases one connection permit.
func (l *serverLimiterHandler) ReleaseConn(ctx context.Context) { l.connLimit.Release(ctx) }

// OnActive implements the remote.InboundHandler interface.
func (l *serverLimiterHandler) OnActive(ctx context.Context, conn net.Conn) (context.Context, error) {
	if err := l.AcquireConn(ctx); err != nil {
		return ctx, err
	}
	return ctx, nil
}

// OnRead implements the remote.InboundHandler interface.
func (l *serverLimiterHandler) OnRead(ctx context.Context, conn net.Conn) (context.Context, error) {
	if !l.qpsLimitPostDecode {
		if err := l.AcquireQPS(ctx); err != nil {
			return ctx, err
		}
	}
	return ctx, nil
}

// OnInactive implements the remote.InboundHandler interface.
func (l *serverLimiterHandler) OnInactive(ctx context.Context, conn net.Conn) context.Context {
	l.ReleaseConn(ctx)
	return ctx
}

// OnMessage implements the remote.InboundHandler interface.
func (l *serverLimiterHandler) OnMessage(ctx context.Context, args, result remote.Message) (context.Context, error) {
	if l.qpsLimitPostDecode {
		if err := l.AcquireQPS(ctx); err != nil {
			return ctx, err
		}
	}
	return ctx, nil
}

func DeepEqual(bound1, bound2 remote.InboundHandler) bool {
	switch b1 := bound1.(type) {
	case *serverLimiterHandler:
		b2, ok := bound2.(*serverLimiterHandler)
		if !ok {
			return false
		}
		return reflect.DeepEqual(b1.connLimit, b2.connLimit) && reflect.DeepEqual(b1.reporter, b2.reporter) &&
			fmt.Sprintf("%T", b1.qpsLimit) == fmt.Sprintf("%T", b2.qpsLimit) &&
			b1.qpsLimitPostDecode == b2.qpsLimitPostDecode
	default:
		return reflect.DeepEqual(bound1, bound2)
	}
}
