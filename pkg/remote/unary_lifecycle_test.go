//go:build !proxyless

package remote

import (
	"errors"
	"net"
	"testing"

	"github.com/cloudwego/kitex/pkg/discovery"
	"github.com/cloudwego/kitex/pkg/remote/transmeta"
	"github.com/cloudwego/kitex/pkg/rpcinfo"
	"github.com/cloudwego/kitex/pkg/rpcinfo/remoteinfo"
	"github.com/cloudwego/kitex/pkg/serviceinfo"
	"github.com/cloudwego/kitex/pkg/utils"
	"github.com/cloudwego/kitex/transport"
)

func TestCheckUnaryLifecycleRole(t *testing.T) {
	cases := []struct {
		name    string
		tp      transport.Protocol
		role    RPCRole
		wantErr bool
	}{
		{name: "client-ttheader", tp: transport.TTHeader, role: Client},
		{name: "client-ttheader-framed", tp: transport.TTHeaderFramed, role: Client},
		{name: "client-framed", tp: transport.Framed, role: Client},
		{name: "client-pure-payload", tp: transport.PurePayload, role: Client, wantErr: true},
		{name: "client-grpc", tp: transport.GRPC, role: Client, wantErr: true},
		{name: "server-ttheader", tp: transport.TTHeader, role: Server},
		{name: "server-ttheader-framed", tp: transport.TTHeaderFramed, role: Server},
		{name: "server-framed", tp: transport.Framed, role: Server},
		{name: "server-pure-payload", tp: transport.PurePayload, role: Server},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := rpcinfo.NewRPCConfig()
			mutable := rpcinfo.AsMutableRPCConfig(cfg)
			mutable.SetPayloadCodec(serviceinfo.Thrift)
			mutable.SetTransportProtocol(tc.tp)
			ri := rpcinfo.NewRPCInfo(nil, nil, rpcinfo.NewInvocation("", ""), cfg, nil)
			defer rpcinfo.PutRPCInfo(ri)
			err := CheckUnaryLifecycleRole(ri, tc.role)
			if tc.wantErr {
				if !errors.Is(err, ErrUnaryLifecycleProtocol) {
					t.Fatalf("err = %v, want ErrUnaryLifecycleProtocol", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestCheckUnaryLifecycleRoleProtocolUsesDeclared(t *testing.T) {
	cfg := rpcinfo.NewRPCConfig()
	mutable := rpcinfo.AsMutableRPCConfig(cfg)
	mutable.SetPayloadCodec(serviceinfo.Thrift)
	// The response decode may have rewritten the config to the effective wire
	// protocol; the declared TTHeader must still pass the client gate.
	mutable.SetTransportProtocol(transport.PurePayload)
	ri := rpcinfo.NewRPCInfo(nil, nil, rpcinfo.NewInvocation("", ""), cfg, nil)
	defer rpcinfo.PutRPCInfo(ri)
	if err := CheckUnaryLifecycleRoleProtocol(ri, transport.TTHeader, Client); err != nil {
		t.Fatal(err)
	}
	if err := CheckUnaryLifecycleRoleProtocol(ri, transport.PurePayload, Client); !errors.Is(err, ErrUnaryLifecycleProtocol) {
		t.Fatalf("declared PurePayload err = %v, want ErrUnaryLifecycleProtocol", err)
	}
}

type unaryAddressConn struct {
	net.Conn
	addr net.Addr
}

func (c unaryAddressConn) RemoteAddr() net.Addr { return c.addr }

type unaryAddressInstance struct {
	discovery.Instance
	addr    net.Addr
	updates int
}

func (i *unaryAddressInstance) Address() net.Addr { return i.addr }

func (i *unaryAddressInstance) RefreshInstanceWithAddr(addr net.Addr) discovery.Instance {
	i.addr = addr
	i.updates++
	return i
}

func TestRefreshUnaryRPCInfoAddress(t *testing.T) {
	for _, role := range []RPCRole{Client, Server} {
		name := "client"
		if role == Server {
			name = "server"
		}
		t.Run(name, func(t *testing.T) {
			initial := utils.NewNetAddr("tcp", "127.0.0.1:8000")
			peer := utils.NewNetAddr("tcp", "127.0.0.1:9000")
			conn := &unaryAddressConn{addr: peer}
			from := rpcinfo.NewEndpointInfo("before", "old-method", initial, nil)
			to := remoteinfo.NewRemoteInfo(&rpcinfo.EndpointBasicInfo{}, "")
			instance := &unaryAddressInstance{addr: initial}
			to.SetInstance(instance)
			ri := rpcinfo.NewRPCInfo(from, to, rpcinfo.NewInvocation("", ""), rpcinfo.NewRPCConfig(), nil)
			defer rpcinfo.PutRPCInfo(ri)
			msg := NewMessage(nil, ri, Call, role)
			defer RecycleMessage(msg)
			h := msg.TransInfo().TransStrInfo()
			h[transmeta.HeaderTransRemoteAddr] = initial.String()
			msg.TransInfo().TransIntInfo()[transmeta.FromService] = "after"
			msg.TransInfo().TransIntInfo()[transmeta.FromMethod] = "new-method"
			endpoint := rpcinfo.EndpointInfo(to)
			if role == Server {
				endpoint = from
			}
			if n := testing.AllocsPerRun(100, func() { RefreshUnaryRPCInfo(msg, conn) }); n != 0 {
				t.Errorf("unchanged address allocated %v objects per refresh", n)
			}
			if endpoint.Address() != initial || instance.updates != 0 {
				t.Fatal("unchanged address was replaced")
			}
			if role == Server && (from.ServiceName() != "after" || from.Method() != "new-method") {
				t.Fatal("address optimization skipped source metadata updates")
			}
			h[transmeta.HeaderTransRemoteAddr] = "127.0.0.1:8001"
			RefreshUnaryRPCInfo(msg, conn)
			if endpoint.Address().Network() != "tcp" || endpoint.Address().String() != h[transmeta.HeaderTransRemoteAddr] {
				t.Fatal("changed header address was not applied")
			}
			delete(h, transmeta.HeaderTransRemoteAddr)
			RefreshUnaryRPCInfo(msg, conn)
			if endpoint.Address() != peer || conn.RemoteAddr() != peer {
				t.Fatal("deleted address did not restore the real peer")
			}
		})
	}
}

func TestRefreshUnaryRPCInfoKeepsBaseCaller(t *testing.T) {
	initial := utils.NewNetAddr("tcp", "127.0.0.1:8000")
	peer := utils.NewNetAddr("tcp", "127.0.0.1:9000")
	conn := &unaryAddressConn{addr: peer}
	// The base meta handler fills From from the Thrift Base before the
	// lifecycle runs. A raw request has no TTHeader to refresh it from.
	from := rpcinfo.NewEndpointInfo("base.caller", "", initial, nil)
	ri := rpcinfo.NewRPCInfo(from, nil, rpcinfo.NewInvocation("", ""), rpcinfo.NewRPCConfig(), nil)
	defer rpcinfo.PutRPCInfo(ri)
	msg := NewMessage(nil, ri, Call, Server)
	defer RecycleMessage(msg)
	RefreshUnaryRPCInfo(msg, conn)
	if got := from.ServiceName(); got != "base.caller" {
		t.Fatalf("From service = %q, want the base caller", got)
	}
	if from.Address() != peer {
		t.Fatalf("From address = %v, want %v", from.Address(), peer)
	}
}
