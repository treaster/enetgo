//go:build integration

package enetgo

import (
	"bytes"
	"net/netip"
	"runtime"
	"testing"
	"time"
)

func TestUDPLoopback(t *testing.T) {
	tests := []struct {
		name    string
		timeout time.Duration
	}{
		{name: "blocking", timeout: 5 * time.Millisecond},
		{name: "nonblocking", timeout: 0},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			testUDPLoopback(t, test.timeout)
		})
	}
}

func testUDPLoopback(t *testing.T, timeout time.Duration) {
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
		clientEvent, clientOK := serviceUDPEvent(t, client, timeout)
		serverEvent, serverOK := serviceUDPEvent(t, server, timeout)
		clientConnected = clientConnected || (clientOK && clientEvent.Type == EventConnect)
		serverConnected = serverConnected || (serverOK && serverEvent.Type == EventConnect)
		runtime.Gosched()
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
		_, _ = serviceUDPEvent(t, client, timeout)
		event, ok := serviceUDPEvent(t, server, timeout)
		if ok && event.Type == EventReceive {
			received = event.Packet.Data
		}
		runtime.Gosched()
	}

	if !bytes.Equal(received, payload) {
		t.Fatalf("received %d bytes, want %d", len(received), len(payload))
	}
}

func serviceUDPEvent(t *testing.T, host *Host, timeout time.Duration) (Event, bool) {
	t.Helper()

	event, ok, err := host.Service(timeout)
	if err != nil {
		t.Fatalf("Service() error = %v", err)
	}
	return event, ok
}
