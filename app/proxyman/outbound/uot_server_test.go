package outbound

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/netip"
	"sync/atomic"
	"testing"
	"time"

	M "github.com/sagernet/sing/common/metadata"
	"github.com/sagernet/sing/common/uot"

	"github.com/0xUnixIO/Xray-core/app/proxyman"
	"github.com/0xUnixIO/Xray-core/common"
	xnet "github.com/0xUnixIO/Xray-core/common/net"
	"github.com/0xUnixIO/Xray-core/common/serial"
	"github.com/0xUnixIO/Xray-core/core"
	"github.com/0xUnixIO/Xray-core/features/outbound"
	"github.com/0xUnixIO/Xray-core/proxy/freedom"
	_ "github.com/0xUnixIO/Xray-core/transport/internet/tcp"
)

func startUoT(t *testing.T, lookup func(context.Context, string) ([]netip.Addr, error)) *uotServerConn {
	t.Helper()
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	c := newUoTServerConn(pc, uot.Version)
	c.lookup = lookup
	c.start()
	t.Cleanup(func() { c.Close() })
	return c
}

func echoServer(t *testing.T) uint16 {
	t.Helper()
	pc, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { pc.Close() })
	go func() {
		b := make([]byte, 2048)
		for {
			n, addr, err := pc.ReadFrom(b)
			if err != nil {
				return
			}
			pc.WriteTo(b[:n], addr)
		}
	}()
	return uint16(pc.LocalAddr().(*net.UDPAddr).Port)
}

func writeAll(t *testing.T, c net.Conn, b []byte) {
	t.Helper()
	done := make(chan error, 1)
	go func() { _, err := c.Write(b); done <- err }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("write: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("写入被卡住：loopInput 没有继续消费输入")
	}
}

func request(t *testing.T, isConnect bool, dest M.Socksaddr) []byte {
	t.Helper()
	var b bytes.Buffer
	if err := uot.WriteRequest(&b, uot.Request{IsConnect: isConnect, Destination: dest}); err != nil {
		t.Fatal(err)
	}
	return b.Bytes()
}

func packet(t *testing.T, dest *M.Socksaddr, payload string) []byte {
	t.Helper()
	var b bytes.Buffer
	if dest != nil {
		if err := uot.AddrParser.WriteAddrPort(&b, *dest); err != nil {
			t.Fatal(err)
		}
	}
	binary.Write(&b, binary.BigEndian, uint16(len(payload)))
	b.WriteString(payload)
	return b.Bytes()
}

func readPayload(t *testing.T, c net.Conn, withAddr bool) string {
	t.Helper()
	type result struct {
		payload string
		err     error
	}
	done := make(chan result, 1)
	go func() {
		if withAddr {
			if _, err := uot.AddrParser.ReadAddrPort(c); err != nil {
				done <- result{err: err}
				return
			}
		}
		var length uint16
		if err := binary.Read(c, binary.BigEndian, &length); err != nil {
			done <- result{err: err}
			return
		}
		b := make([]byte, length)
		_, err := io.ReadFull(c, b)
		done <- result{string(b), err}
	}()
	select {
	case r := <-done:
		if r.err != nil {
			t.Fatalf("read: %v", r.err)
		}
		return r.payload
	case <-time.After(2 * time.Second):
		t.Fatal("没有收到回包")
		return ""
	}
}

// 解析失败不能重试打转，也不能在连接关闭后继续跑。
func TestUoTConnectResolveFailureDoesNotSpin(t *testing.T) {
	var lookups atomic.Int64
	c := startUoT(t, func(context.Context, string) ([]netip.Addr, error) {
		lookups.Add(1)
		return nil, errors.New("no such host")
	})
	writeAll(t, c, request(t, true, M.Socksaddr{Fqdn: "nx.example.com", Port: 9}))
	for range 50 {
		writeAll(t, c, packet(t, nil, "ping"))
	}
	time.Sleep(200 * time.Millisecond)
	if n := lookups.Load(); n != 1 {
		t.Fatalf("解析失败后 50 个包触发了 %d 次查询，应为 1", n)
	}
	c.Close()
	time.Sleep(100 * time.Millisecond)
	if n := lookups.Load(); n != 1 {
		t.Fatalf("连接关闭后仍在查询：%d 次", n)
	}
}

// 关闭连接必须打断正在进行的解析。
func TestUoTCloseCancelsLookup(t *testing.T) {
	started, cancelled := make(chan struct{}), make(chan struct{})
	c := startUoT(t, func(ctx context.Context, _ string) ([]netip.Addr, error) {
		close(started)
		<-ctx.Done()
		close(cancelled)
		return nil, ctx.Err()
	})
	writeAll(t, c, request(t, true, M.Socksaddr{Fqdn: "slow.example.com", Port: 9}))
	writeAll(t, c, packet(t, nil, "ping"))
	<-started
	c.Close()
	select {
	case <-cancelled:
	case <-time.After(2 * time.Second):
		t.Fatal("关闭连接没有取消解析")
	}
}

func TestUoTConnectResolvesOncePerConnection(t *testing.T) {
	port := echoServer(t)
	var lookups atomic.Int64
	c := startUoT(t, func(context.Context, string) ([]netip.Addr, error) {
		lookups.Add(1)
		return []netip.Addr{netip.MustParseAddr("2001:db8::1"), netip.MustParseAddr("127.0.0.1")}, nil
	})
	writeAll(t, c, request(t, true, M.Socksaddr{Fqdn: "ok.example.com", Port: port}))
	for range 20 {
		writeAll(t, c, packet(t, nil, "ping"))
		if got := readPayload(t, c, false); got != "ping" {
			t.Fatalf("回包 %q", got)
		}
	}
	if n := lookups.Load(); n != 1 {
		t.Fatalf("20 个包触发了 %d 次查询，应为 1", n)
	}
}

// 非 connect 模式下，解析失败只丢当前包，后面的包不能错位。
func TestUoTResolveFailureKeepsStreamInSync(t *testing.T) {
	port := echoServer(t)
	c := startUoT(t, func(context.Context, string) ([]netip.Addr, error) {
		return nil, errors.New("no such host")
	})
	writeAll(t, c, request(t, false, M.Socksaddr{Addr: netip.IPv4Unspecified()}))
	writeAll(t, c, packet(t, &M.Socksaddr{Fqdn: "nx.example.com", Port: 9}, "lost"))
	writeAll(t, c, packet(t, &M.Socksaddr{Addr: netip.MustParseAddr("127.0.0.1"), Port: port}, "kept"))
	if got := readPayload(t, c, true); got != "kept" {
		t.Fatalf("回包 %q，应为 kept", got)
	}
}

// 走真实的 Handler.Dial：拨号 UoT 魔术地址必须落到本文件的服务端，并能正常收发。
func TestDialMagicAddressServesUoT(t *testing.T) {
	port := echoServer(t)
	instance, err := core.New(&core.Config{})
	common.Must(err)
	t.Cleanup(func() { instance.Close() })
	common.Must(instance.AddFeature((outbound.Manager)(new(Manager))))
	ctx := context.WithValue(context.Background(), core.XrayKey(1), instance)
	h, err := NewHandler(ctx, &core.OutboundHandlerConfig{
		Tag:            "direct",
		SenderSettings: serial.ToTypedMessage(&proxyman.SenderConfig{}),
		ProxySettings:  serial.ToTypedMessage(&freedom.Config{}),
	})
	common.Must(err)

	c, err := h.(*Handler).Dial(ctx, xnet.TCPDestination(xnet.DomainAddress(uot.MagicAddress), 0))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	if _, ok := c.(*uotServerConn); !ok {
		t.Fatalf("拨号得到 %T，应为 *uotServerConn", c)
	}
	writeAll(t, c, request(t, true, M.Socksaddr{Addr: netip.MustParseAddr("127.0.0.1"), Port: port}))
	writeAll(t, c, packet(t, nil, "ping"))
	if got := readPayload(t, c, false); got != "ping" {
		t.Fatalf("回包 %q", got)
	}
}
