# Remaining work and known weaknesses

These are candidates for future work, not all release blockers. Prioritize them based on whether the library is being used only by our game or exposed to other ENet implementations.

## 1. Verify Go-to-C interoperability

No C differential testing has been performed. Build dedicated Go and C test binaries against the upstream C source in `../game2/enet_src` and verify:

- Connect/verify-connect handshake and peer/session IDs
- Reliable, unreliable, and unsequenced delivery
- Fragmented and unreliable-fragmented packets
- ACKs, retransmission, duplicate suppression, and disconnects
- Channel ordering and multiple channels
- MTU/checksum-size interactions
- Behavior with the default configuration and no optional checksum/compressor

Start with packet captures or scripted peer processes. Add loss, reordering, duplication, and corruption cases once basic interoperability works.

Document every intentional wire-format or behavioral divergence. In particular, the optional checksum and range-coder formats are Go-specific.

## 2. Decide the security model

ENet does not provide encryption or strong peer authentication, and this port does not add either. `CRC32Checksum` is only an integrity check.

Before exposing the protocol to untrusted networks, decide whether to:

- Add a separate authenticated encryption layer
- Use a transport such as QUIC instead
- Explicitly restrict deployment to trusted networks

Also review unauthenticated handshake resource exhaustion, packet amplification, per-peer memory limits, and rate limiting.

## 3. Audit protocol edge cases and state machines

The implementation is covered by tests, but several subtle areas deserve a dedicated audit against the C source:

- Reliable-window accounting and wraparound behavior. The current channel-window bookkeeping is not a complete transcription of ENet's `windowWrap` logic.
- Sequence-number wraparound for reliable and unreliable channels
- Fragment reassembly with overlaps, duplicates, missing fragments, and out-of-order fragments
- Timeout/retransmission behavior with many in-flight reliable commands
- Disconnect state transitions, especially simultaneous disconnects and reconnects
- Bandwidth-limit and throttle behavior under changing peer counts
- Stale dispatch-queue entries when peers are reset and reused
- Malformed datagrams with valid checksums/compressors

Add targeted regression tests for each issue found rather than relying only on fuzzing.

## 4. Expand robustness and platform testing

- Run tests in CI on Linux, Windows, and macOS.
- Add IPv6 loopback coverage or narrow the documented support claim.
- Add longer soak tests with many peers and sustained packet loss/reordering.
- Consider randomized state-machine tests in addition to the existing packet-loss tests.
- Keep the real-UDP integration test bounded; it currently uses a deadline and short service timeouts, so it may need adjustment for constrained CI runners.
- Run fuzz targets regularly and retain any crash-producing corpus entries.

## 5. Profile and optimize

The current implementation favors clarity over allocation efficiency. Benchmark before optimizing, but likely areas include:

- Per-datagram receive buffer reuse is in place; inspect remaining per-packet allocations in send/receive paths.
- `RangeCoder` allocates a fresh context map and model per packet. Its current throughput may be unsuitable for compressing every snapshot for many peers.
- Packet sends copy caller data, and broadcasts copy independently for each peer.
- Reliable command lookup/removal is linear in queue length.
- Fragment reassembly allocates full packet storage and a fragment bitmap per in-flight packet.
- The range coder's format and per-packet model reset should be evaluated against a standard-library compressor or a reusable model if compression becomes important.

Add benchmarks for representative snapshot sizes, peer counts, and entity/projectile traffic before changing the design.

## 6. Fill API and feature gaps

Decide whether any of these matter to the game or to library completeness:

- C API/ABI compatibility
- Custom allocator callbacks
- Generic TCP socket helpers
- ENet-compatible checksum callback format
- ENet-compatible range-coder format
- More expressive intercept events
- Runtime statistics reset/export and additional metrics
- Peer iteration and lookup helpers
- Context cancellation/deadlines for service operations
- Explicit `Close` behavior for connected peers

## 7. Integrate with the game

The library is not yet used by `../game2`. Integration work includes:

- Add a local module dependency or versioned release
- Define game-level message framing and versioning above `Packet`
- Run a server-authoritative simulation at a fixed tick
- Send client input commands rather than authoritative transforms
- Add snapshot/delta replication, interpolation, and client prediction/reconciliation as needed
- Avoid treating per-entity reliable packets as the default replication strategy for bullet-heaven-scale entity counts
- Add connection/authentication policy, reconnect behavior, and server browser/join flow
- Test exported Linux, Windows, and macOS builds

## 8. Packaging and documentation

- Add a short usage example and API walkthrough.
- Add CI for formatting, vet, unit tests, race tests, and integration tests.
- Decide when to tag a version and how to handle compatibility-breaking API changes.
- Keep `README.md`, `AGENT_CONTEXT.md`, and this file current as the architecture changes.
