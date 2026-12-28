# enet

A Go-native, channel-oriented reliable UDP transport inspired by
[ENet](https://github.com/lsalzman/enet).

This module is intended to be useful for games rather than to provide a C API
or ABI compatibility layer. The wire protocol follows ENet 1.3.x where that is
straightforward, but byte-for-byte and behavioral compatibility are not yet
guaranteed.

## Status

The implementation includes:

- Connection handshake and peer slots
- Channels with reliable, unreliable, and unsequenced delivery
- Acknowledgements, retransmission, RTT estimation, and timeouts
- Fragmentation and reassembly
- Packet throttling and bandwidth controls
- Broadcast
- Optional CRC32 checksums and range-coder compression (Go-specific formats)
- IPv4 and IPv6 UDP addresses through `netip.AddrPort`

There is no encryption or peer authentication. The optional checksum is an
integrity check, not a security mechanism.

## Concurrency model

A `Host` owns its UDP socket and is serviced explicitly through `Service`,
`CheckEvents`, and `Flush`. The package does not start background goroutines.

A `Host` is not safe for concurrent use. Callers that service it from multiple
goroutines must provide their own synchronization.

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

## License

This is a derivative work based on ENet's protocol and design. ENet's MIT
copyright and permission notice are retained in `LICENSE`.
