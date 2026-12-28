package enetgo

import (
	"net/netip"
	"testing"
	"time"
)

func FuzzParseCommand(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{0x01, 0x02, 0x03})
	f.Add([]byte{uint8(commandConnect), 0xFF, 0, 1, 0, 0})
	f.Add(bytesOfLength(commandSize(uint8(commandConnect))))

	f.Fuzz(func(t *testing.T, data []byte) {
		command, size, ok := parseCommand(data)
		if !ok {
			return
		}
		if size < protocolCommandHeaderSize || size > len(data) {
			t.Fatalf("invalid command size %d for %d bytes", size, len(data))
		}
		if commandSize(command.command) != size {
			t.Fatalf("command size changed after parsing")
		}
	})
}

func FuzzHandleDatagram(f *testing.F) {
	f.Add([]byte{})
	f.Add([]byte{uint8(commandPing), 0xFF, 0, 1})
	f.Add([]byte{uint8(commandSendReliable) | protocolCommandFlagAcknowledge, 0, 0, 1, 0, 3, 'a', 'b', 'c'})

	f.Fuzz(func(t *testing.T, payload []byte) {
		network := newFakeNetwork()
		clock := &fakeClock{now: time.Unix(10000, 0)}
		address := netip.MustParseAddrPort("127.0.0.1:11001")
		remote := netip.MustParseAddrPort("127.0.0.1:11002")
		transport := &fakeTransport{
			address: address,
			network: network,
		}
		network.transports[address] = transport

		config := HostConfig{
			Address:      &address,
			PeerCount:    1,
			ChannelLimit: 2,
			RandomSeed:   1,
		}
		host, err := newHostWithTransport(config, transport, clock)
		if err != nil {
			t.Fatalf("newHostWithTransport() error = %v", err)
		}
		defer host.Close()

		peer := host.peers[0]
		peer.state = peerStateConnected
		peer.address = remote
		peer.outgoingPeerID = 0
		peer.incomingSessionID = 0
		peer.outgoingSessionID = 0
		host.initializeChannels(peer, 2)

		datagram := append([]byte{0, 0}, payload...)
		host.handleDatagram(remote, datagram)
	})
}

func bytesOfLength(length int) []byte {
	return make([]byte, length)
}
