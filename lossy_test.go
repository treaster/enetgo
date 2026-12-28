package enetgo

import (
	"encoding/binary"
	"math/rand"
	"net/netip"
	"testing"
	"time"
)

func TestReliableDeliveryUnderPacketLoss(t *testing.T) {
	network := newFakeNetwork()
	random := rand.New(rand.NewSource(99))
	network.drop = func(from Address, to Address, data []byte) bool {
		return random.Intn(100) < 15
	}

	clock := &fakeClock{now: time.Unix(18000, 0)}
	serverAddress := netip.MustParseAddrPort("127.0.0.1:10151")
	clientAddress := netip.MustParseAddrPort("127.0.0.1:10152")

	server := newTestHost(t, network, serverAddress, clock, HostConfig{
		PeerCount:    1,
		ChannelLimit: 1,
		RandomSeed:   81,
	})
	client := newTestHost(t, network, clientAddress, clock, HostConfig{
		PeerCount:    1,
		ChannelLimit: 1,
		RandomSeed:   82,
	})

	var clientPeer *Peer
	connectTestHosts(t, client, &clientPeer, server, serverAddress)

	const packetCount = 50
	for index := 0; index < packetCount; index++ {
		payload := make([]byte, 4)
		binary.BigEndian.PutUint32(payload, uint32(index))
		err := clientPeer.Send(0, NewPacket(payload, PacketReliable))
		if err != nil {
			t.Fatalf("Send(%d) error = %v", index, err)
		}
	}

	received := 0
	for step := 0; step < 20000 && received < packetCount; step++ {
		clock.Advance(5 * time.Millisecond)
		serviceEvent(t, client)

		for {
			event, ok := serviceEvent(t, server)
			if !ok {
				break
			}
			if event.Type == EventDisconnect {
				t.Fatalf("server disconnected after %d packets", received)
			}
			if event.Type != EventReceive {
				continue
			}

			got := binary.BigEndian.Uint32(event.Packet.Data)
			if got != uint32(received) {
				t.Fatalf("received index %d after %d ordered packets", got, received)
			}
			received++
		}
	}

	if received != packetCount {
		t.Fatalf("received %d packets, want %d", received, packetCount)
	}
}

func TestUnreliableDeliveryUnderPacketLoss(t *testing.T) {
	network := newFakeNetwork()
	random := rand.New(rand.NewSource(100))
	network.drop = func(from Address, to Address, data []byte) bool {
		return random.Intn(100) < 20
	}

	clock := &fakeClock{now: time.Unix(19000, 0)}
	serverAddress := netip.MustParseAddrPort("127.0.0.1:10161")
	clientAddress := netip.MustParseAddrPort("127.0.0.1:10162")

	server := newTestHost(t, network, serverAddress, clock, HostConfig{
		PeerCount:    1,
		ChannelLimit: 1,
		RandomSeed:   83,
	})
	client := newTestHost(t, network, clientAddress, clock, HostConfig{
		PeerCount:    1,
		ChannelLimit: 1,
		RandomSeed:   84,
	})

	var clientPeer *Peer
	connectTestHosts(t, client, &clientPeer, server, serverAddress)

	const packetCount = 100
	for index := 0; index < packetCount; index++ {
		payload := make([]byte, 4)
		binary.BigEndian.PutUint32(payload, uint32(index))
		err := clientPeer.Send(0, NewPacket(payload, 0))
		if err != nil {
			t.Fatalf("Send(%d) error = %v", index, err)
		}
	}

	last := -1
	for step := 0; step < 10; step++ {
		serviceEvent(t, client)
		for {
			event, ok := serviceEvent(t, server)
			if !ok {
				break
			}
			if event.Type != EventReceive {
				continue
			}

			got := int(binary.BigEndian.Uint32(event.Packet.Data))
			if got <= last {
				t.Fatalf("received stale unreliable index %d after %d", got, last)
			}
			last = got
		}
	}

	if last < 0 {
		t.Fatal("no unreliable packets were delivered")
	}
}
