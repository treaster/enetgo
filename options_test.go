package enetgo

import (
	"net/netip"
	"testing"
	"time"
)

func TestHostOptionsAndStats(t *testing.T) {
	network := newFakeNetwork()
	clock := &fakeClock{now: time.Unix(15000, 0)}
	serverAddress := netip.MustParseAddrPort("127.0.0.1:10121")
	clientAddress := netip.MustParseAddrPort("127.0.0.1:10122")

	server := newTestHost(t, network, serverAddress, clock, HostConfig{
		PeerCount:         2,
		ChannelLimit:      2,
		IncomingBandwidth: 100000,
		OutgoingBandwidth: 100000,
		RandomSeed:        51,
	})
	client := newTestHost(t, network, clientAddress, clock, HostConfig{
		PeerCount:         1,
		ChannelLimit:      2,
		IncomingBandwidth: 100000,
		OutgoingBandwidth: 100000,
		RandomSeed:        52,
	})

	server.SetChannelLimit(1)
	server.SetBandwidthLimit(200000, 200000)
	server.SetCompressor(NewRangeCoder())
	server.SetChecksum(CRC32Checksum)
	client.SetCompressor(NewRangeCoder())
	client.SetChecksum(CRC32Checksum)

	var clientPeer *Peer
	connectTestHosts(t, client, &clientPeer, server, serverAddress)

	if clientPeer.ChannelCount() != 1 {
		t.Fatalf("ChannelCount() = %d, want 1", clientPeer.ChannelCount())
	}
	if clientPeer.MTU() == 0 {
		t.Fatal("MTU() = 0")
	}
	if clientPeer.RemotePeerID() == protocolMaximumPeerID {
		t.Fatal("RemotePeerID() was not negotiated")
	}

	err := clientPeer.Send(0, NewPacket([]byte("stats"), PacketReliable))
	if err != nil {
		t.Fatalf("Send() error = %v", err)
	}
	serviceEvent(t, client)
	serviceEvent(t, server)

	clientStats := client.Stats()
	if clientStats.SentPackets == 0 || clientStats.SentData == 0 {
		t.Fatalf("client stats = %#v", clientStats)
	}
	serverStats := server.Stats()
	if serverStats.ReceivedPackets == 0 || serverStats.ReceivedData == 0 {
		t.Fatalf("server stats = %#v", serverStats)
	}
	if server.ConnectedPeers() != 1 {
		t.Fatalf("ConnectedPeers() = %d, want 1", server.ConnectedPeers())
	}
}
