package enetgo

import (
	"encoding/binary"
	"net/netip"
	"testing"
	"time"
)

func TestManyReliablePacketsRemainOrdered(t *testing.T) {
	network := newFakeNetwork()
	clock := &fakeClock{now: time.Unix(16000, 0)}
	serverAddress := netip.MustParseAddrPort("127.0.0.1:10131")
	clientAddress := netip.MustParseAddrPort("127.0.0.1:10132")

	server := newTestHost(t, network, serverAddress, clock, HostConfig{
		PeerCount:    1,
		ChannelLimit: 1,
		RandomSeed:   61,
	})
	client := newTestHost(t, network, clientAddress, clock, HostConfig{
		PeerCount:    1,
		ChannelLimit: 1,
		RandomSeed:   62,
	})

	var clientPeer *Peer
	connectTestHosts(t, client, &clientPeer, server, serverAddress)

	const packetCount = 200
	for index := 0; index < packetCount; index++ {
		payload := make([]byte, 4)
		binary.BigEndian.PutUint32(payload, uint32(index))
		err := clientPeer.Send(0, NewPacket(payload, PacketReliable))
		if err != nil {
			t.Fatalf("Send(%d) error = %v", index, err)
		}
	}

	received := 0
	for step := 0; step < 20 && received < packetCount; step++ {
		serviceEvent(t, client)
		for {
			event, ok := serviceEvent(t, server)
			if !ok {
				break
			}
			if event.Type != EventReceive {
				continue
			}

			got := binary.BigEndian.Uint32(event.Packet.Data)
			if got != uint32(received) {
				t.Fatalf("packet %d contains index %d", received, got)
			}
			received++
		}
	}

	if received != packetCount {
		t.Fatalf("received %d packets, want %d", received, packetCount)
	}
}
