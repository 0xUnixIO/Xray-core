package shadowsocks_2022

import (
	"context"
	"encoding/base64"
	"io"
	"net"
	"testing"
	"time"

	"github.com/sagernet/sing-shadowsocks/shadowaead_2022"
	M "github.com/sagernet/sing/common/metadata"

	"github.com/0xUnixIO/Xray-core/app/policy"
	"github.com/0xUnixIO/Xray-core/app/proxyman"
	"github.com/0xUnixIO/Xray-core/common"
	xnet "github.com/0xUnixIO/Xray-core/common/net"
	"github.com/0xUnixIO/Xray-core/common/protocol"
	"github.com/0xUnixIO/Xray-core/common/serial"
	"github.com/0xUnixIO/Xray-core/common/session"
	"github.com/0xUnixIO/Xray-core/core"
	"github.com/0xUnixIO/Xray-core/features/routing"
	"github.com/0xUnixIO/Xray-core/proxy"
	"github.com/0xUnixIO/Xray-core/transport"
	"github.com/0xUnixIO/Xray-core/transport/pipe"

	_ "github.com/0xUnixIO/Xray-core/app/dispatcher"
	_ "github.com/0xUnixIO/Xray-core/app/proxyman/inbound"
	_ "github.com/0xUnixIO/Xray-core/app/proxyman/outbound"
)

const (
	testMethod    = "2022-blake3-aes-128-gcm"
	testHandshake = time.Second // policy 的握手超时以秒为单位
)

func testKey(b byte) string {
	key := make([]byte, 16)
	for i := range key {
		key[i] = b
	}
	return base64.StdEncoding.EncodeToString(key)
}

type echoDispatcher struct{ routing.Dispatcher }

func (echoDispatcher) Dispatch(context.Context, xnet.Destination) (*transport.Link, error) {
	r, w := pipe.New(pipe.WithoutSizeLimit())
	return &transport.Link{Reader: r, Writer: w}, nil
}

type testInbound struct {
	proxy.Inbound
	clientKey string
}

func testInbounds(t *testing.T, ctx context.Context) map[string]testInbound {
	t.Helper()
	account := serial.ToTypedMessage(&Account{Key: testKey(2)})
	single, err := NewServer(ctx, &ServerConfig{Method: testMethod, Key: testKey(1), Email: "u"})
	common.Must(err)
	multi, err := NewMultiServer(ctx, &MultiUserServerConfig{Method: testMethod, Key: testKey(1), Users: []*protocol.User{{Email: "u", Account: account}}})
	common.Must(err)
	relay, err := NewRelayServer(ctx, &RelayServerConfig{Method: testMethod, Key: testKey(1), Destinations: []*RelayDestination{{
		Key: testKey(2), Email: "u", Address: xnet.NewIPOrDomain(xnet.LocalHostIP), Port: 1,
	}}})
	common.Must(err)
	return map[string]testInbound{
		"single": {single, testKey(1)},
		"multi":  {multi, testKey(1) + ":" + testKey(2)},
		"relay":  {relay, testKey(1) + ":" + testKey(2)},
	}
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	instance, err := core.New(&core.Config{App: []*serial.TypedMessage{
		serial.ToTypedMessage(&policy.Config{Level: map[uint32]*policy.Policy{
			0: {Timeout: &policy.Policy_Timeout{Handshake: &policy.Second{Value: uint32(testHandshake / time.Second)}}},
		}}),
		serial.ToTypedMessage(&proxyman.InboundConfig{}),
		serial.ToTypedMessage(&proxyman.OutboundConfig{}),
	}})
	common.Must(err)
	t.Cleanup(func() { instance.Close() })
	return context.WithValue(context.Background(), core.XrayKey(1), instance)
}

func serve(t *testing.T, ctx context.Context, in proxy.Inbound) (net.Conn, <-chan error) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	common.Must(err)
	defer ln.Close()
	client, err := net.Dial("tcp", ln.Addr().String())
	common.Must(err)
	server, err := ln.Accept()
	common.Must(err)
	t.Cleanup(func() { client.Close(); server.Close() })
	ctx = session.ContextWithInbound(ctx, &session.Inbound{Source: xnet.DestinationFromAddr(server.RemoteAddr()), Conn: server})
	done := make(chan error, 1)
	go func() { done <- in.Process(ctx, xnet.Network_TCP, server, echoDispatcher{}) }()
	return client, done
}

// 连上来却不发数据的连接必须在握手超时后结束。
func TestSilentConnectionEndsAfterHandshakeTimeout(t *testing.T) {
	ctx := testContext(t)
	for name, in := range testInbounds(t, ctx) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			_, done := serve(t, ctx, in.Inbound)
			select {
			case <-done:
				t.Fatal("还没到握手超时，连接就被关掉了")
			case <-time.After(testHandshake / 2):
			}
			select {
			case <-done:
			case <-time.After(3 * time.Second):
				t.Fatalf("静默连接没有在握手超时(%s)后结束", testHandshake)
			}
		})
	}
}

// 握手成功后必须清掉读超时，安静一段时间的正常连接不能被它掐断。
func TestHandshakeDeadlineClearedAfterSuccess(t *testing.T) {
	ctx := testContext(t)
	for name, in := range testInbounds(t, ctx) {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			raw, done := serve(t, ctx, in.Inbound)
			method, err := shadowaead_2022.NewWithPassword(testMethod, in.clientKey, nil)
			common.Must(err)
			client, err := method.DialConn(raw, M.ParseSocksaddr("192.0.2.1:80"))
			common.Must(err)
			for _, msg := range []string{"first", "after"} {
				if _, err := client.Write([]byte(msg)); err != nil {
					t.Fatalf("write %q: %v", msg, err)
				}
				raw.SetReadDeadline(time.Now().Add(2 * time.Second))
				got := make([]byte, len(msg))
				if name == "relay" {
					// 中继不解密负载，回显的是密文，只确认连接仍在转发。
					if _, err := io.ReadFull(raw, got); err != nil {
						t.Fatalf("relay echo %q: %v", msg, err)
					}
				} else if _, err := io.ReadFull(client, got); err != nil || string(got) != msg {
					t.Fatalf("echo %q: got %q, err %v", msg, got, err)
				}
				if msg == "first" {
					select {
					case err := <-done:
						t.Fatalf("握手成功的连接被握手超时掐断: %v", err)
					case <-time.After(testHandshake * 3 / 2):
					}
				}
			}
		})
	}
}
