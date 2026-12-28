package enetgo

import (
	"net/netip"
	"testing"
	"time"
)

func TestDisconnectLaterFlushesQueuedPackets(t *testing.T) {
	network := newFakeNetwork()
	clock := &fakeClock{now: time.Unix(14000, 0)}
	serverAddress := netip.MustParseAddrPort("127.0.0.1:10111")
	clientAddress := netip.MustParseAddrPort("127.0.0.1:10112")

	server := newTestHost(t, network, serverAddress, clock, HostConfig{
		PeerCount:    1,
		ChannelLimit: 1,
		RandomSeed:   41,
	})
	client := newTestHost(t, network, clientAddress, clock, HostConfig{
		PeerCount:    1,
		ChannelLimit: 1,
		RandomSeed:   42,
	})

	var clientPeer *Peer
	connectTestHosts(t, client, &clientPeer, server, serverAddress)

	payload := []byte("deliver before disconnect")
	err := clientPeer.Send(0, NewPacket(payload, PacketReliable))
	if err != nil {
		t.Fatalf("Send() error = %v", err)
	}
	clientPeer.DisconnectLater(5)
	serviceEvent(t, client)

	received := false
	disconnected := false
	for step := 0; step < 8 && (!received || !disconnected); step++ {
		serverEvent, serverOK := serviceEvent(t, server)
		if serverOK && serverEvent.Type == EventReceive {
			if string(serverEvent.Packet.Data) != string(payload) {
				t.Fatalf("payload = %q, want %q", serverEvent.Packet.Data, payload)
			}
			received = true
		}
		if serverOK && serverEvent.Type == EventDisconnect {
			if serverEvent.Data != 5 {
				t.Fatalf("disconnect data = %d, want 5", serverEvent.Data)
			}
			disconnected = true
		}

		clientEvent, clientOK := serviceEvent(t, client)
		if clientOK && clientEvent.Type == EventDisconnect {
			disconnected = true
		}
	}

	if !received {
		t.Fatal("queued packet was not delivered before disconnect")
	}
	if !disconnected {
		t.Fatal("disconnect was not observed")
	}
}
