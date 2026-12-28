package enetgo

import (
	"net/netip"
	"testing"
	"time"
)

func TestInterceptCanConsumeDatagrams(t *testing.T) {
	network := newFakeNetwork()
	clock := &fakeClock{now: time.Unix(20000, 0)}
	serverAddress := netip.MustParseAddrPort("127.0.0.1:10171")
	clientAddress := netip.MustParseAddrPort("127.0.0.1:10172")

	intercepted := 0
	server := newTestHost(t, network, serverAddress, clock, HostConfig{
		PeerCount:  1,
		RandomSeed: 91,
		Intercept: func(from Address, datagram []byte) bool {
			intercepted++
			return true
		},
	})
	client := newTestHost(t, network, clientAddress, clock, HostConfig{
		PeerCount:  1,
		RandomSeed: 92,
	})

	peer, err := client.Connect(serverAddress, 1, 0)
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}
	serviceEvent(t, client)
	serviceEvent(t, server)

	if intercepted == 0 {
		t.Fatal("intercept was not called")
	}
	if peer.State() != PeerConnecting {
		t.Fatalf("peer state = %v, want connecting", peer.State())
	}
	if server.ConnectedPeers() != 0 {
		t.Fatalf("ConnectedPeers() = %d, want 0", server.ConnectedPeers())
	}
}
