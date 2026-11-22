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

package rpcinfo

import (
	"sync"

	"github.com/cloudwego/kitex/internal"
	"github.com/cloudwego/kitex/pkg/stats"
)

var (
	inlineRPCInfoPool       sync.Pool
	inlineClientRPCInfoPool sync.Pool
)

func init() {
	inlineRPCInfoPool.New = newInlineRPCInfo
	inlineClientRPCInfoPool.New = newInlineClientRPCInfo
}

type inlineRPCInfo struct {
	from       endpointInfo
	to         endpointInfo
	invocation invocation
	config     rpcConfig
	stats      rpcStats
}

// From implements the RPCInfo interface.
func (r *inlineRPCInfo) From() EndpointInfo { return &r.from }

// To implements the RPCInfo interface.
func (r *inlineRPCInfo) To() EndpointInfo { return &r.to }

// Invocation implements the RPCInfo interface.
func (r *inlineRPCInfo) Invocation() Invocation { return &r.invocation }

// Config implements the RPCInfo interface.
func (r *inlineRPCInfo) Config() RPCConfig { return &r.config }

// Stats implements the RPCInfo interface.
func (r *inlineRPCInfo) Stats() RPCStats { return &r.stats }

func (r *inlineRPCInfo) reset() {
	r.from.zero()
	r.to.zero()
	r.invocation.zero()
	r.config.initialize()
	r.stats.Reset()
}

// Recycle reuses the inlineRPCInfo.
func (r *inlineRPCInfo) Recycle() {
	if !PoolEnabled() {
		return
	}
	r.reset()
	inlineRPCInfoPool.Put(r)
}

// NewRPCInfoWithInlineFields creates an RPCInfo using inlined concrete fields,
// avoiding separate pool allocations for from, to, invocation, config, and stats.
// The returned RPCInfo's From(), To(), Invocation(), Config(), and Stats() return
// pointers to the inlined fields. Use AsMutable* to modify them after creation.
func NewRPCInfoWithInlineFields() RPCInfo {
	return inlineRPCInfoPool.Get().(*inlineRPCInfo)
}

func newInlineRPCInfo() interface{} {
	once.Do(func() {
		stats.FinishInitialization()
		maxEventNum = stats.MaxEventNum()
	})
	r := &inlineRPCInfo{}
	r.config.initialize()
	r.stats.eventMap = make([]event, maxEventNum)
	return r
}

// inlineClientRPCInfo keeps the client's RemoteInfo (To) outside the inline
// struct because the client mutates instance and tags during discovery and
// retry. The other five components stay inlined.
type inlineClientRPCInfo struct {
	inlineRPCInfo
	remoteTo EndpointInfo
}

// To implements the RPCInfo interface.
func (r *inlineClientRPCInfo) To() EndpointInfo { return r.remoteTo }

// Recycle reuses the client RPCInfo and returns the RemoteInfo to its pool.
func (r *inlineClientRPCInfo) Recycle() {
	if !PoolEnabled() {
		return
	}
	if v, ok := r.remoteTo.(internal.Reusable); ok {
		v.Recycle()
	}
	r.inlineRPCInfo.reset()
	r.remoteTo = nil
	inlineClientRPCInfoPool.Put(r)
}

func newInlineClientRPCInfo() interface{} {
	r := &inlineClientRPCInfo{}
	once.Do(func() {
		stats.FinishInitialization()
		maxEventNum = stats.MaxEventNum()
	})
	r.config.initialize()
	r.stats.eventMap = make([]event, maxEventNum)
	return r
}

// NewClientRPCInfoWithInlineFields creates a client RPCInfo with inlined
// from/invocation/config/stats and an external RemoteInfo for To(). The
// caller must fill From(), Invocation(), and Config() before publishing it.
func NewClientRPCInfoWithInlineFields(to EndpointInfo) RPCInfo {
	r := inlineClientRPCInfoPool.Get().(*inlineClientRPCInfo)
	r.remoteTo = to
	return r
}
