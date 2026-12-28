// Package enetgo implements a reliable, channel-oriented UDP transport inspired
// by ENet.
//
// A Host owns a UDP socket and a fixed set of peers. Hosts are serviced
// explicitly by calling Service, CheckEvents, or Flush; the package does not
// start background goroutines. A Host must not be accessed concurrently.
//
// The wire protocol is intended to remain close to ENet 1.3.x, but the Go API
// is not a C compatibility layer. Packets sent through a Peer are copied into
// the host's outbound queues and may be reused by the caller after Send
// returns.
package enetgo
