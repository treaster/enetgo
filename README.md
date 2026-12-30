# enetgo

A Go clone of the C implementation of
[ENet](https://github.com/lsalzman/enet), a reliable, channel-oriented UDP
transport.

This implementation was **shamelessly cloned from the C implementation by
AI**. The C source was used as the reference for the protocol, state machines,
and behavior. The goal is to provide a useful Go-native library, not a C API or
ABI compatibility layer.

## Compatibility confidence

**Confidence in full compatibility with the C version is low.**

The wire format and protocol state machines were modeled closely on ENet
1.3.x, and basic traffic using the default configuration may interoperate.
However, no Go-to-C interoperability testing has been performed. Compatibility
should be treated as unverified and potentially incomplete, especially around:

- Sequence-number wraparound and reliable-window behavior
- Retransmission, timeout, and throttling edge cases
- Fragment reassembly and duplicate suppression
- Disconnect and reconnect state transitions

The optional checksum and range-coder formats are Go-specific and are **not**
compatible with ENet's corresponding formats.

Do not use this implementation with C ENet peers in production until
dedicated differential tests have established the required compatibility.

## Features

The implementation includes:

- Connection handshake and peer slots
- Channels with reliable, unreliable, and unsequenced delivery
- Acknowledgements, retransmission, RTT estimation, and timeouts
- Fragmentation and reassembly
- Packet throttling and bandwidth controls
- Broadcast
- Optional CRC32 checksums and range-coder compression
- IPv4 and IPv6 UDP addresses through `netip.AddrPort`

There is no encryption or peer authentication. The optional checksum is an
integrity check, not a security mechanism.

## Concurrency model

A `Host` owns its UDP socket and is serviced explicitly through `Service`,
`CheckEvents`, and `Flush`. The package does not start background goroutines.

A `Host` is not safe for concurrent use. Callers that service it from multiple
goroutines must provide their own synchronization.

## Windows transport

On Windows, zero-timeout reads use Winsock `WSAPoll` for readiness and then
read the datagram through Go's UDP stack. This avoids Go's unimplemented
`syscall.Recvfrom` wrapper and the risks of issuing synchronous `WSARecvFrom`
calls on Go's overlapped socket. It uses `golang.org/x/sys/windows`; no Cgo is
required.

Current limitations:

- This is not a complete native Winsock receive path. Only readiness polling
  uses Winsock; the datagram read still goes through Go.
- Each zero-timeout read performs `SyscallConn`, `Control`, and `WSAPoll`.
  That overhead may matter at high packet rates and should be benchmarked.
- Any nonzero `WSAPoll` readiness flags are treated as readable, including
  error and hangup flags. The subsequent read surfaces the actual error.
- The Windows path has been exercised with the game, but the automated test
  suite has not yet been run on Windows. Run `go test ./...` and
  `go test -tags=integration ./...` on Windows when possible.

## Quick start

The following two programs demonstrate a minimal request/response exchange.
The server listens on UDP port 9000. The client connects, sends a message, and
prints the server's reply.

Both programs use this helper, which services the host and dispatches events
until no more are immediately available:

```go
func serviceHost(host *enetgo.Host, handle func(enetgo.Event) error) error {
	for {
		event, ok, err := host.Service(time.Millisecond)
		if err != nil {
			return err
		}
		if !ok {
			return nil
		}
		if err := handle(event); err != nil {
			return err
		}
	}
}
```

`Service(time.Millisecond)` waits briefly for network activity. In a fixed-tick
game loop, use `Service(0)` to perform a nonblocking poll instead.

### Server

```go
package main

import (
	"log"
	"net/netip"
	"time"

	"github.com/treaster/enetgo"
)

func main() {
	address := netip.MustParseAddrPort("0.0.0.0:9000")
	host, err := enetgo.NewHost(enetgo.HostConfig{
		Address:      &address,
		PeerCount:    64,
		ChannelLimit: 2,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer host.Close()

	log.Printf("listening on %s", host.Address())

	for {
		err := serviceHost(host, func(event enetgo.Event) error {
			switch event.Type {
			case enetgo.EventConnect:
				log.Printf("client connected: peer=%d", event.Peer.ID())

			case enetgo.EventReceive:
				log.Printf("server received %q", event.Packet.Data)
				reply := enetgo.NewPacket(
					[]byte("hello from server"),
					enetgo.PacketReliable,
				)
				return event.Peer.Send(0, reply)

			case enetgo.EventDisconnect:
				log.Printf("client disconnected: peer=%d", event.Peer.ID())
			}
			return nil
		})
		if err != nil {
			log.Fatal(err)
		}
	}
}
```

### Client

```go
package main

import (
	"errors"
	"log"
	"net/netip"
	"time"

	"github.com/treaster/enetgo"
)

func main() {
	host, err := enetgo.NewHost(enetgo.HostConfig{
		PeerCount:    1,
		ChannelLimit: 2,
	})
	if err != nil {
		log.Fatal(err)
	}
	defer host.Close()

	serverAddress := netip.MustParseAddrPort("127.0.0.1:9000")
	peer, err := host.Connect(serverAddress, 2, 0)
	if err != nil {
		log.Fatal(err)
	}

	done := false
	for !done {
		err := serviceHost(host, func(event enetgo.Event) error {
			switch event.Type {
			case enetgo.EventConnect:
				log.Printf("connected to server")
				message := enetgo.NewPacket(
					[]byte("hello from client"),
					enetgo.PacketReliable,
				)
				return peer.Send(0, message)

			case enetgo.EventReceive:
				log.Printf("client received %q", event.Packet.Data)
				done = true

			case enetgo.EventDisconnect:
				return errors.New("server disconnected")
			}
			return nil
		})
		if err != nil {
			log.Fatal(err)
		}
	}
}
```

`Peer.Send` copies the packet payload, so the caller may reuse its buffer
after the call returns. Channel IDs range from `0` to
`peer.ChannelCount() - 1`.

## Tests

Run the fast, deterministic unit tests:

```sh
go test ./...
```

The tests use a fake clock and an in-memory transport; they do not use
`time.Sleep` or depend on wall-clock timing.

Run the loopback UDP integration test separately:

```sh
go test -tags=integration ./...
```

Fuzz targets are included for the wire parser, datagram handler, and range
coder. See `AGENT_CONTEXT.md` for commands and additional project context, and
`REMAINING_WORK.md` for known weaknesses and future work.

## License

This is a derivative work based on ENet's protocol, design, and implementation.
ENet's MIT copyright and permission notice are retained in `LICENSE`.
