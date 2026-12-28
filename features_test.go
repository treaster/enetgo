package enetgo

import (
	"bytes"
	"net/netip"
	"testing"
	"time"
)

func TestChecksumRejectsCorruptedDatagram(t *testing.T) {
	network := newFakeNetwork()
	clock := &fakeClock{now: time.Unix(7000, 0)}
	serverAddress := netip.MustParseAddrPort("127.0.0.1:10061")
	clientAddress := netip.MustParseAddrPort("127.0.0.1:10062")

	config := HostConfig{
		PeerCount:    1,
		ChannelLimit: 1,
		Checksum:     CRC32Checksum,
	}
	server := newTestHost(t, network, serverAddress, clock, config)
	config.RandomSeed = 14
	server.randomSeed = 14
	config.RandomSeed = 13
	client := newTestHost(t, network, clientAddress, clock, config)

	var clientPeer *Peer
	connectTestHosts(t, client, &clientPeer, server, serverAddress)

	corrupt := true
	network.drop = func(from Address, to Address, data []byte) bool {
		if corrupt && from == clientAddress && to == serverAddress {
			data[len(data)-1] ^= 0xFF
			corrupt = false
		}
		return false
	}

	payload := []byte("checksum protected")
	err := clientPeer.Send(0, NewPacket(payload, PacketReliable))
	if err != nil {
		t.Fatalf("Send() error = %v", err)
	}
	serviceEvent(t, client)

	_, ok := serviceEvent(t, server)
	if ok {
		t.Fatal("server accepted a corrupted datagram")
	}

	clock.Advance(600 * time.Millisecond)
	serviceEvent(t, client)
	event, ok := serviceEvent(t, server)
	if !ok || event.Type != EventReceive {
		t.Fatalf("server event = %#v, %v; want retransmitted packet", event, ok)
	}
	if !bytes.Equal(event.Packet.Data, payload) {
		t.Fatalf("payload = %q, want %q", event.Packet.Data, payload)
	}
}

func TestCompressedDelivery(t *testing.T) {
	network := newFakeNetwork()
	clock := &fakeClock{now: time.Unix(8000, 0)}
	serverAddress := netip.MustParseAddrPort("127.0.0.1:10071")
	clientAddress := netip.MustParseAddrPort("127.0.0.1:10072")

	server := newTestHost(t, network, serverAddress, clock, HostConfig{
		PeerCount:    1,
		ChannelLimit: 1,
		RandomSeed:   15,
		Compressor:   NewRangeCoder(),
	})
	client := newTestHost(t, network, clientAddress, clock, HostConfig{
		PeerCount:    1,
		ChannelLimit: 1,
		RandomSeed:   16,
		Compressor:   NewRangeCoder(),
	})

	var clientPeer *Peer
	connectTestHosts(t, client, &clientPeer, server, serverAddress)

	payload := bytes.Repeat([]byte("compressible payload "), 1000)
	err := clientPeer.Send(0, NewPacket(payload, PacketReliable))
	if err != nil {
		t.Fatalf("Send() error = %v", err)
	}
	serviceEvent(t, client)

	event, ok := serviceEvent(t, server)
	if !ok || event.Type != EventReceive {
		t.Fatalf("server event = %#v, %v; want receive", event, ok)
	}
	if !bytes.Equal(event.Packet.Data, payload) {
		t.Fatalf("decompressed payload differs: got %d bytes, want %d", len(event.Packet.Data), len(payload))
	}
}
