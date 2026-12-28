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
