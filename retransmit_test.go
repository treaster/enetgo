package enetgo

import (
	"net/netip"
	"testing"
	"time"
)

func TestReliableRetransmission(t *testing.T) {
	network := newFakeNetwork()
	clock := &fakeClock{now: time.Unix(6000, 0)}
	serverAddress := netip.MustParseAddrPort("127.0.0.1:10051")
	clientAddress := netip.MustParseAddrPort("127.0.0.1:10052")

	server := newTestHost(t, network, serverAddress, clock, HostConfig{
		PeerCount:    1,
		ChannelLimit: 1,
		RandomSeed:   11,
	})
	client := newTestHost(t, network, clientAddress, clock, HostConfig{
		PeerCount:    1,
		ChannelLimit: 1,
		RandomSeed:   12,
	})

	var clientPeer *Peer
	connectTestHosts(t, client, &clientPeer, server, serverAddress)

	drop := true
	network.drop = func(from Address, to Address, data []byte) bool {
		if drop && from == clientAddress && to == serverAddress {
			drop = false
			return true
		}
		return false
	}

	payload := []byte("retransmit me")
	err := clientPeer.Send(0, NewPacket(payload, PacketReliable))
	if err != nil {
		t.Fatalf("Send() error = %v", err)
	}
	serviceEvent(t, client)

	_, ok := serviceEvent(t, server)
	if ok {
		t.Fatal("server received a deliberately dropped packet")
	}

	clock.Advance(600 * time.Millisecond)
	serviceEvent(t, client)
	event, ok := serviceEvent(t, server)
	if !ok || event.Type != EventReceive {
		t.Fatalf("server event = %#v, %v; want retransmitted packet", event, ok)
	}
	if string(event.Packet.Data) != string(payload) {
		t.Fatalf("payload = %q, want %q", event.Packet.Data, payload)
	}
}
