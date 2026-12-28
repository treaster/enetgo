# Agent context

## Purpose and scope

This repository is a Go-native, channel-oriented reliable UDP transport inspired by ENet. It is being developed as a side project for the game in `../game2`.

The goal is a useful game networking library, not a C API/ABI binding. Wire compatibility with ENet 1.3.x is desirable where inexpensive, but it is not yet verified and must not be assumed. The optional checksum and range-coder formats are Go-specific.

The user has authorized the agent to write code and manage commits **in this repository only**. That authorization does not extend to `../game2`, `../game2/enet_src`, or other sibling repositories.

## Repository layout

- Module: `github.com/treaster/enetgo`
- Go version: 1.27.2
- Runtime dependencies: none
- Upstream C reference: `../game2/enet_src` (read-only reference material)
- Intended consumer: `../game2`

Important files:

- `protocol.go`: wire command types, sizes, and encoding/decoding
- `host.go`: host construction, configuration, connection initiation, service loop, and lifecycle
- `peer.go`: peer state, queues, send/fragmentation, disconnect operations, and public peer accessors
- `send.go`: outgoing command scheduling, ACKs, retransmission, timeout handling, and datagram construction
- `receive.go`: datagram parsing and protocol command handlers
- `incoming.go`: reliable/unreliable receive queues, reassembly, duplicate suppression, and event dispatch
- `transport.go`: real UDP transport and IPv4-mapped address normalization
- `bandwidth.go`: throttling and bandwidth allocation
- `rangecoder.go`: independent adaptive order-2 compressor
- `checksum.go`: optional CRC32 integrity check
- `intercept.go`: raw-datagram interception hook
- `host_options.go`, `peer_options.go`: operational/configuration API

## Architecture and invariants

- A `Host` owns one UDP transport and a fixed array of peer slots.
- There are no background goroutines. Callers must invoke `Service`, `CheckEvents`, or `Flush`.
- A `Host` is not safe for concurrent use.
- `Service(timeout)` processes traffic and returns at most one event. `CheckEvents` only dispatches already-queued events; it does not perform socket I/O.
- Sent packets are copied into outbound queues. The caller may reuse its packet buffer after `Send` returns.
- Received packet data is owned by the receiver.
- `Peer.Data` is application-owned state.
- `HostConfig.Address == nil` binds an ephemeral UDP port.
- `Peer.Disconnect` discards queued packets. `Peer.DisconnectLater` waits for queued reliable traffic to drain before disconnecting.
- Sequence numbers, timeouts, and throttling are protocol state and must use the injected clock/service-time path, not wall-clock sleeps.

## Testing

Fast deterministic tests:

```sh
go test ./...
```

Race-enabled tests:

```sh
go test -race ./...
```

Real loopback UDP tests, kept behind a build tag:

```sh
go test -tags=integration ./...
```

Fuzz targets:

```sh
go test -run=FuzzParseCommand -fuzz=FuzzParseCommand ./...
go test -run=FuzzHandleDatagram -fuzz=FuzzHandleDatagram ./...
go test -run=FuzzRangeCoderRoundTrip -fuzz=FuzzRangeCoderRoundTrip ./...
```

The default tests use `fakeClock` and `fakeTransport` in `host_test.go`. They must not use `time.Sleep` or otherwise depend on wall-clock timing. The integration test is the exception: it uses bounded deadlines and real UDP, which is why it is behind the `integration` build tag.

## Compatibility notes

- Default datagrams (no checksum or compressor) are intended to follow ENet 1.3.x wire formats.
- No Go-to-C interoperability testing has been performed yet.
- `CRC32Checksum` is not ENet's checksum callback format.
- `RangeCoder` is an independent adaptive order-2 implementation and is not compatible with ENet's range coder.
- The C implementation's allocator callbacks, generic TCP socket API, and C ABI are intentionally not reproduced.
- Go's `netip.AddrPort` is used for addresses; IPv4-mapped IPv6 addresses are normalized to IPv4.

## License

This is a derivative work based on ENet's protocol and design. `LICENSE` retains ENet's MIT copyright and permission notice.
