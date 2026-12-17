package outbound

import (
	"context"
	"encoding/binary"
	"io"
	"net"
	"net/netip"
	"sync"
	"time"

	"github.com/sagernet/sing/common/buf"
	M "github.com/sagernet/sing/common/metadata"
	"github.com/sagernet/sing/common/uot"

	"github.com/0xUnixIO/Xray-core/common/errors"
)

const (
	// uotResolveTimeout 是单次域名解析的上限。
	uotResolveTimeout = 10 * time.Second
	// uotResolveRetryAfter 是解析失败后多久内直接丢包、不再重新查询。
	uotResolveRetryAfter = 5 * time.Second
	// uotMaxResolved 是单条连接缓存的域名数上限，防止客户端刷不同域名撑大内存。
	uotMaxResolved = 1024
)

// uotServerConn 是 UDP-over-TCP 的服务端，替代 sing 的 uot.ServerConn。
//
// sing 的实现解析域名失败时直接 continue：connect 模式下目标固定、又没有读走任何输入，
// 于是原地无限重试解析，连接关闭后也不会停，只能重启进程；非 connect 模式下则漏读
// 长度和负载，后续数据全部错位。解析成功时它也是每个包都重新查一次 DNS。
//
// 这里先把整个包读完再解析，所以关闭连接一定能让循环退出；同一域名在连接内只解析一次，
// 也避免了 DNS 轮询把同一条 QUIC 流的包发往不同地址。
type uotServerConn struct {
	net.PacketConn
	version int

	// 由 loopInput 在启动 loopOutput 之前写入，之后只读。
	isConnect   bool
	destination M.Socksaddr

	inputReader, outputReader *io.PipeReader
	inputWriter, outputWriter *io.PipeWriter

	ctx       context.Context
	cancel    context.CancelFunc
	closeOnce sync.Once

	lookup   func(ctx context.Context, host string) ([]netip.Addr, error)
	resolved map[string]uotResolved // 仅 loopInput 访问
}

type uotResolved struct {
	addr    netip.Addr // 无效值表示解析失败
	retryAt time.Time  // 仅解析失败时有意义
}

func newUoTServerConn(packetConn net.PacketConn, version int) *uotServerConn {
	c := &uotServerConn{
		PacketConn: packetConn,
		version:    version,
		lookup: func(ctx context.Context, host string) ([]netip.Addr, error) {
			return net.DefaultResolver.LookupNetIP(ctx, "ip", host)
		},
		resolved: make(map[string]uotResolved),
	}
	c.ctx, c.cancel = context.WithCancel(context.Background())
	c.inputReader, c.inputWriter = io.Pipe()
	c.outputReader, c.outputWriter = io.Pipe()
	return c
}

func (c *uotServerConn) start() {
	go c.loopInput()
}

func (c *uotServerConn) Read(b []byte) (int, error) {
	return c.outputReader.Read(b)
}

func (c *uotServerConn) Write(b []byte) (int, error) {
	return c.inputWriter.Write(b)
}

func (c *uotServerConn) RemoteAddr() net.Addr {
	return M.Socksaddr{Fqdn: "pipe"}
}

func (c *uotServerConn) Close() error {
	c.closeOnce.Do(func() {
		c.cancel()
		c.inputReader.Close()
		c.inputWriter.Close()
		c.outputReader.Close()
		c.outputWriter.Close()
		c.PacketConn.Close()
	})
	return nil
}

func (c *uotServerConn) loopInput() {
	defer c.Close()

	if c.version == uot.Version {
		request, err := uot.ReadRequest(c.inputReader)
		if err != nil {
			return
		}
		c.isConnect = request.IsConnect
		c.destination = request.Destination
	}
	go c.loopOutput()

	buffer := buf.NewPacket()
	defer buffer.Release()
	for {
		destination := c.destination
		if !c.isConnect {
			var err error
			destination, err = uot.AddrParser.ReadAddrPort(c.inputReader)
			if err != nil {
				return
			}
		}
		// 必须先读完整个包再解析地址，解析失败才能只丢这一个包。
		var length uint16
		if err := binary.Read(c.inputReader, binary.BigEndian, &length); err != nil {
			return
		}
		buffer.Reset()
		if _, err := buffer.ReadFullFrom(c.inputReader, int(length)); err != nil {
			return
		}
		if !destination.IsIP() {
			addr, ok := c.resolve(destination.Fqdn)
			if !ok {
				continue
			}
			destination = M.Socksaddr{Addr: addr, Port: destination.Port}
		}
		if _, err := c.WriteTo(buffer.Bytes(), destination.UDPAddr()); err != nil {
			return
		}
	}
}

// resolve 返回域名对应的地址，IPv4 优先（与 net.ResolveUDPAddr 一致）。
func (c *uotServerConn) resolve(host string) (netip.Addr, bool) {
	if r, ok := c.resolved[host]; ok && (r.addr.IsValid() || time.Now().Before(r.retryAt)) {
		return r.addr, r.addr.IsValid()
	}

	ctx, cancel := context.WithTimeout(c.ctx, uotResolveTimeout)
	addrs, err := c.lookup(ctx, host)
	cancel()

	var picked netip.Addr
	for _, addr := range addrs {
		addr = addr.Unmap()
		if addr.Is4() {
			picked = addr
			break
		}
		if !picked.IsValid() {
			picked = addr
		}
	}
	if !picked.IsValid() && c.ctx.Err() == nil {
		errors.LogInfoInner(c.ctx, err, "uot: failed to resolve ", host, ", dropping packets")
	}

	if len(c.resolved) >= uotMaxResolved {
		clear(c.resolved)
	}
	c.resolved[host] = uotResolved{addr: picked, retryAt: time.Now().Add(uotResolveRetryAfter)}
	return picked, picked.IsValid()
}

func (c *uotServerConn) loopOutput() {
	defer c.Close()

	buffer := buf.NewPacket()
	defer buffer.Release()
	for {
		buffer.Reset()
		n, addr, err := buffer.ReadPacketFrom(c)
		if err != nil {
			return
		}
		if !c.isConnect {
			if err := uot.AddrParser.WriteAddrPort(c.outputWriter, M.SocksaddrFromNet(addr)); err != nil {
				return
			}
		}
		if err := binary.Write(c.outputWriter, binary.BigEndian, uint16(n)); err != nil {
			return
		}
		if _, err := buffer.WriteTo(c.outputWriter); err != nil {
			return
		}
	}
}
