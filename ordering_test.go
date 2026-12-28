package enetgo

import (
	"net/netip"
	"testing"
	"time"
)

func TestReliableDeliveryIsOrdered(t *testing.T) {
	network := newFakeNetwork()
	clock := &fakeClock{now: time.Unix(11000, 0)}
	serverAddress := netip.MustParseAddrPort("127.0.0.1:10081")
	clientAddress := netip.MustParseAddrPort("127.0.0.1:10082")

	server := newTestHost(t, network, serverAddress, clock, HostConfig{
		PeerCount:    1,
		ChannelLimit: 1,
		RandomSeed:   31,
	})
	client := newTestHost(t, network, clientAddress, clock, HostConfig{
		PeerCount:    1,
		ChannelLimit: 1,
		RandomSeed:   32,
	})

	var clientPeer *Peer
	connectTestHosts(t, client, &clientPeer, server, serverAddress)

	var held []fakeDatagram
	network.drop = func(from Address, to Address, data []byte) bool {
		if from == clientAddress && to == serverAddress {
			held = append(held, fakeDatagram{
				address: from,
				data:    append([]byte(nil), data...),
			})
			return true
		}
		return false
	}

	err := clientPeer.Send(0, NewPacket([]byte("first"), PacketReliable))
	if err != nil {
		t.Fatalf("Send(first) error = %v", err)
	}
	serviceEvent(t, client)

	err = clientPeer.Send(0, NewPacket([]byte("second"), PacketReliable))
	if err != nil {
		t.Fatalf("Send(second) error = %v", err)
	}
	serviceEvent(t, client)

	if len(held) != 2 {
		t.Fatalf("held %d datagrams, want 2", len(held))
	}

	network.drop = nil
	serverTransport := network.transports[serverAddress]
	serverTransport.inbound = append(serverTransport.inbound, held[1], held[0])

	first, ok := serviceEvent(t, server)
	if !ok || first.Type != EventReceive || string(first.Packet.Data) != "first" {
		t.Fatalf("first event = %#v, %v", first, ok)
	}
	second, ok := serviceEvent(t, server)
	if !ok || second.Type != EventReceive || string(second.Packet.Data) != "second" {
		t.Fatalf("second event = %#v, %v", second, ok)
	}
}

func TestUnreliableDeliveryDropsStalePackets(t *testing.T) {
	network := newFakeNetwork()
	clock := &fakeClock{now: time.Unix(12000, 0)}
	serverAddress := netip.MustParseAddrPort("127.0.0.1:10091")
	clientAddress := netip.MustParseAddrPort("127.0.0.1:10092")

	server := newTestHost(t, network, serverAddress, clock, HostConfig{
		PeerCount:    1,
		ChannelLimit: 1,
		RandomSeed:   33,
	})
	client := newTestHost(t, network, clientAddress, clock, HostConfig{
		PeerCount:    1,
		ChannelLimit: 1,
		RandomSeed:   34,
	})

	var clientPeer *Peer
	connectTestHosts(t, client, &clientPeer, server, serverAddress)

	var held []fakeDatagram
	network.drop = func(from Address, to Address, data []byte) bool {
		if from == clientAddress && to == serverAddress {
			held = append(held, fakeDatagram{
				address: from,
				data:    append([]byte(nil), data...),
			})
			return true
		}
		return false
	}

	_ = clientPeer.Send(0, NewPacket([]byte("old"), 0))
	serviceEvent(t, client)
	_ = clientPeer.Send(0, NewPacket([]byte("new"), 0))
	serviceEvent(t, client)
	_ = clientPeer.Send(0, NewPacket([]byte("unsequenced old"), PacketUnsequenced))
	serviceEvent(t, client)
	_ = clientPeer.Send(0, NewPacket([]byte("unsequenced new"), PacketUnsequenced))
	serviceEvent(t, client)

	packets := make([]fakeDatagram, 0, 4)
	for _, datagram := range held {
		_, _, headerSize, _ := parseProtocolHeader(datagram.data)
		command, _, ok := parseCommand(datagram.data[headerSize:])
		if ok && command.dataLength > 0 {
			packets = append(packets, datagram)
		}
	}
	if len(packets) != 4 {
		t.Fatalf("captured %d data datagrams, want 4", len(packets))
	}

	network.drop = nil
	serverTransport := network.transports[serverAddress]
	serverTransport.inbound = append(serverTransport.inbound, packets[1], packets[0], packets[2], packets[3])

	first, ok := serviceEvent(t, server)
	if !ok || string(first.Packet.Data) != "new" {
		t.Fatalf("first event = %#v, %v, payload=%q", first, ok, first.Packet.Data)
	}
	second, ok := serviceEvent(t, server)
	if !ok || string(second.Packet.Data) != "unsequenced old" {
		t.Fatalf("second event = %#v, %v, payload=%q", second, ok, second.Packet.Data)
	}
	third, ok := serviceEvent(t, server)
	if !ok || string(third.Packet.Data) != "unsequenced new" {
		t.Fatalf("third event = %#v, %v", third, ok)
	}
	_, ok = serviceEvent(t, server)
	if ok {
		t.Fatal("stale unreliable packet was delivered")
	}
}

func TestBroadcastToMultiplePeers(t *testing.T) {
	network := newFakeNetwork()
	clock := &fakeClock{now: time.Unix(13000, 0)}
	serverAddress := netip.MustParseAddrPort("127.0.0.1:10101")
	client1Address := netip.MustParseAddrPort("127.0.0.1:10102")
	client2Address := netip.MustParseAddrPort("127.0.0.1:10103")

	server := newTestHost(t, network, serverAddress, clock, HostConfig{
		PeerCount:    2,
		ChannelLimit: 1,
		RandomSeed:   35,
	})
	client1 := newTestHost(t, network, client1Address, clock, HostConfig{
		PeerCount:    1,
		ChannelLimit: 1,
		RandomSeed:   36,
	})
	client2 := newTestHost(t, network, client2Address, clock, HostConfig{
		PeerCount:    1,
		ChannelLimit: 1,
		RandomSeed:   37,
	})

	var peer1 *Peer
	connectTestHosts(t, client1, &peer1, server, serverAddress)
	var peer2 *Peer
	connectTestHosts(t, client2, &peer2, server, serverAddress)

	payload := []byte("broadcast")
	err := server.Broadcast(0, NewPacket(payload, PacketReliable))
	if err != nil {
		t.Fatalf("Broadcast() error = %v", err)
	}
	serviceEvent(t, server)

	event1, ok := serviceEvent(t, client1)
	if !ok || event1.Type != EventReceive || string(event1.Packet.Data) != "broadcast" {
		t.Fatalf("client1 event = %#v, %v", event1, ok)
	}
	event2, ok := serviceEvent(t, client2)
	if !ok || event2.Type != EventReceive || string(event2.Packet.Data) != "broadcast" {
		t.Fatalf("client2 event = %#v, %v", event2, ok)
	}
}
