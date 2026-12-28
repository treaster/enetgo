//go:build integration

package enetgo

import (
	"bytes"
	"net/netip"
	"testing"
	"time"
)

func TestUDPLoopback(t *testing.T) {
	server, err := NewHost(HostConfig{
		PeerCount:    2,
		ChannelLimit: 2,
		RandomSeed:   21,
	})
	if err != nil {
		t.Fatalf("NewHost(server) error = %v", err)
	}
	defer server.Close()

	client, err := NewHost(HostConfig{
		PeerCount:    1,
		ChannelLimit: 2,
		RandomSeed:   22,
	})
	if err != nil {
		t.Fatalf("NewHost(client) error = %v", err)
	}
	defer client.Close()

	serverAddress := netip.AddrPortFrom(netip.MustParseAddr("127.0.0.1"), server.Address().Port())
	peer, err := client.Connect(serverAddress, 2, 99)
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	clientConnected := false
	serverConnected := false
	for (!clientConnected || !serverConnected) && time.Now().Before(deadline) {
		clientEvent := serviceUDP(t, client)
		serverEvent := serviceUDP(t, server)
		clientConnected = clientConnected || clientEvent
		serverConnected = serverConnected || serverEvent
	}
	if !clientConnected || !serverConnected {
		t.Fatal("timed out waiting for UDP handshake")
	}

	payload := bytes.Repeat([]byte("udp payload "), 1000)
	err = peer.Send(1, NewPacket(payload, PacketReliable))
	if err != nil {
		t.Fatalf("Send() error = %v", err)
	}

	var received []byte
	deadline = time.Now().Add(2 * time.Second)
	for received == nil && time.Now().Before(deadline) {
		serviceUDP(t, client)
		event, ok, err := server.Service(5 * time.Millisecond)
		if err != nil {
			t.Fatalf("server Service() error = %v", err)
		}
		if ok && event.Type == EventReceive {
			received = event.Packet.Data
		}
	}

	if !bytes.Equal(received, payload) {
		t.Fatalf("received %d bytes, want %d", len(received), len(payload))
	}
}

func serviceUDP(t *testing.T, host *Host) bool {
	t.Helper()

	event, ok, err := host.Service(5 * time.Millisecond)
	if err != nil {
		t.Fatalf("Service() error = %v", err)
	}
	return ok && event.Type == EventConnect
}
