package enetgo

import (
	"bytes"
	"net/netip"
	"testing"
	"time"
)

type fakeClock struct {
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	return c.now
}

func (c *fakeClock) Advance(duration time.Duration) {
	c.now = c.now.Add(duration)
}

type fakeDatagram struct {
	address Address
	data    []byte
}

type fakeNetwork struct {
	transports map[Address]*fakeTransport
	drop       func(from Address, to Address, data []byte) bool
}

func newFakeNetwork() *fakeNetwork {
	network := &fakeNetwork{
		transports: make(map[Address]*fakeTransport),
	}
	return network
}

type fakeTransport struct {
	address Address
	network *fakeNetwork
	inbound []fakeDatagram
	closed  bool
}

func (t *fakeTransport) ReadPacket(buffer []byte, timeout time.Duration) (int, Address, bool, error) {
	if t.closed {
		return 0, Address{}, false, ErrClosed
	}
	if len(t.inbound) == 0 {
		return 0, Address{}, false, nil
	}

	datagram := t.inbound[0]
	t.inbound = t.inbound[1:]
	count := copy(buffer, datagram.data)
	return count, datagram.address, true, nil
}

func (t *fakeTransport) WritePacket(buffer []byte, address Address) error {
	if t.closed {
		return ErrClosed
	}

	if t.network.drop != nil && t.network.drop(t.address, address, buffer) {
		return nil
	}

	target := t.network.transports[address]
	if target == nil || target.closed {
		return nil
	}

	target.inbound = append(target.inbound, fakeDatagram{
		address: t.address,
		data:    append([]byte(nil), buffer...),
	})
	return nil
}

func (t *fakeTransport) LocalAddress() Address {
	return t.address
}

func (t *fakeTransport) Close() error {
	t.closed = true
	return nil
}

func newTestHost(t *testing.T, network *fakeNetwork, address Address, clock *fakeClock, config HostConfig) *Host {
	t.Helper()

	transport := &fakeTransport{
		address: address,
		network: network,
	}
	network.transports[address] = transport

	config.Address = &address
	host, err := newHostWithTransport(config, transport, clock)
	if err != nil {
		t.Fatalf("newHostWithTransport() error = %v", err)
	}
	t.Cleanup(func() {
		_ = host.Close()
	})
	return host
}

func serviceEvent(t *testing.T, host *Host) (Event, bool) {
	t.Helper()

	event, ok, err := host.Service(0)
	if err != nil {
		t.Fatalf("Service() error = %v", err)
	}
	return event, ok
}

func connectTestHosts(t *testing.T, client *Host, clientPeer **Peer, server *Host, serverAddress Address) {
	t.Helper()

	peer, err := client.Connect(serverAddress, 4, 42)
	if err != nil {
		t.Fatalf("Connect() error = %v", err)
	}
	*clientPeer = peer

	serviceEvent(t, client)
	serviceEvent(t, server)

	event, ok := serviceEvent(t, client)
	if !ok || event.Type != EventConnect {
		t.Fatalf("client event = %#v, %v; want connect", event, ok)
	}

	event, ok = serviceEvent(t, server)
	if !ok || event.Type != EventConnect {
		t.Fatalf("server event = %#v, %v; want connect", event, ok)
	}
	if event.Data != 42 {
		t.Fatalf("server connect data = %d, want 42", event.Data)
	}
}

func TestHostHandshakeAndReliableDelivery(t *testing.T) {
	network := newFakeNetwork()
	clock := &fakeClock{now: time.Unix(1000, 0)}
	serverAddress := netip.MustParseAddrPort("127.0.0.1:10001")
	clientAddress := netip.MustParseAddrPort("127.0.0.1:10002")

	server := newTestHost(t, network, serverAddress, clock, HostConfig{
		PeerCount:    4,
		ChannelLimit: 4,
		RandomSeed:   1,
	})
	client := newTestHost(t, network, clientAddress, clock, HostConfig{
		PeerCount:    1,
		ChannelLimit: 4,
		RandomSeed:   2,
	})

	var clientPeer *Peer
	connectTestHosts(t, client, &clientPeer, server, serverAddress)

	var serverPeer *Peer
	for _, peer := range server.peers {
		if peer.state == peerStateConnected {
			serverPeer = peer
			break
		}
	}
	if serverPeer == nil {
		t.Fatal("server has no connected peer")
	}

	payload := []byte("hello, reliable world")
	err := clientPeer.Send(0, NewPacket(payload, PacketReliable))
	if err != nil {
		t.Fatalf("Send() error = %v", err)
	}
	serviceEvent(t, client)

	event, ok := serviceEvent(t, server)
	if !ok || event.Type != EventReceive {
		t.Fatalf("server event = %#v, %v; want receive", event, ok)
	}
	if event.Channel != 0 {
		t.Fatalf("channel = %d, want 0", event.Channel)
	}
	if !bytes.Equal(event.Packet.Data, payload) {
		t.Fatalf("payload = %q, want %q", event.Packet.Data, payload)
	}

	// The server's acknowledgement should be processed without generating an
	// application-visible event.
	_, ok = serviceEvent(t, client)
	if ok {
		t.Fatal("client produced an unexpected event while processing an acknowledgement")
	}
}

func TestFragmentedDelivery(t *testing.T) {
	network := newFakeNetwork()
	clock := &fakeClock{now: time.Unix(2000, 0)}
	serverAddress := netip.MustParseAddrPort("127.0.0.1:10011")
	clientAddress := netip.MustParseAddrPort("127.0.0.1:10012")

	server := newTestHost(t, network, serverAddress, clock, HostConfig{
		PeerCount:    2,
		ChannelLimit: 2,
		RandomSeed:   3,
	})
	client := newTestHost(t, network, clientAddress, clock, HostConfig{
		PeerCount:    1,
		ChannelLimit: 2,
		RandomSeed:   4,
	})

	var clientPeer *Peer
	connectTestHosts(t, client, &clientPeer, server, serverAddress)

	payload := make([]byte, 10000)
	for index := range payload {
		payload[index] = byte(index * 31)
	}

	tests := []struct {
		name  string
		flags PacketFlags
	}{
		{name: "reliable", flags: PacketReliable},
		{name: "unreliable", flags: PacketUnreliableFragment},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := clientPeer.Send(1, NewPacket(payload, test.flags))
			if err != nil {
				t.Fatalf("Send() error = %v", err)
			}
			serviceEvent(t, client)

			event, ok := serviceEvent(t, server)
			if !ok || event.Type != EventReceive {
				t.Fatalf("server event = %#v, %v; want receive", event, ok)
			}
			if event.Channel != 1 {
				t.Fatalf("channel = %d, want 1", event.Channel)
			}
			if !bytes.Equal(event.Packet.Data, payload) {
				t.Fatalf("fragmented payload differs: got %d bytes", len(event.Packet.Data))
			}
		})
	}
}

func TestGracefulDisconnect(t *testing.T) {
	network := newFakeNetwork()
	clock := &fakeClock{now: time.Unix(3000, 0)}
	serverAddress := netip.MustParseAddrPort("127.0.0.1:10021")
	clientAddress := netip.MustParseAddrPort("127.0.0.1:10022")

	server := newTestHost(t, network, serverAddress, clock, HostConfig{
		PeerCount:    2,
		ChannelLimit: 2,
		RandomSeed:   5,
	})
	client := newTestHost(t, network, clientAddress, clock, HostConfig{
		PeerCount:    1,
		ChannelLimit: 2,
		RandomSeed:   6,
	})

	var clientPeer *Peer
	connectTestHosts(t, client, &clientPeer, server, serverAddress)

	clientPeer.Disconnect(7)
	serviceEvent(t, client)

	event, ok := serviceEvent(t, server)
	if !ok || event.Type != EventDisconnect {
		t.Fatalf("server event = %#v, %v; want disconnect", event, ok)
	}
	if event.Data != 7 {
		t.Fatalf("disconnect data = %d, want 7", event.Data)
	}

	event, ok = serviceEvent(t, client)
	if !ok || event.Type != EventDisconnect {
		t.Fatalf("client event = %#v, %v; want disconnect", event, ok)
	}
}

func TestReliableTimeoutWithFakeClock(t *testing.T) {
	network := newFakeNetwork()
	clock := &fakeClock{now: time.Unix(4000, 0)}
	serverAddress := netip.MustParseAddrPort("127.0.0.1:10031")
	clientAddress := netip.MustParseAddrPort("127.0.0.1:10032")

	server := newTestHost(t, network, serverAddress, clock, HostConfig{
		PeerCount:    2,
		ChannelLimit: 2,
		RandomSeed:   7,
	})
	client := newTestHost(t, network, clientAddress, clock, HostConfig{
		PeerCount:    1,
		ChannelLimit: 2,
		RandomSeed:   8,
	})

	var clientPeer *Peer
	connectTestHosts(t, client, &clientPeer, server, serverAddress)

	// Drop all subsequent traffic from the client to the server.
	network.drop = func(from Address, to Address, data []byte) bool {
		return from == clientAddress && to == serverAddress
	}

	err := clientPeer.Send(0, NewPacket([]byte("unacknowledged"), PacketReliable))
	if err != nil {
		t.Fatalf("Send() error = %v", err)
	}
	serviceEvent(t, client)

	clock.Advance(31 * time.Second)
	event, ok := serviceEvent(t, client)
	if !ok || event.Type != EventDisconnect {
		t.Fatalf("client event = %#v, %v; want timeout disconnect", event, ok)
	}
}

func TestPacketSendCopiesCallerData(t *testing.T) {
	network := newFakeNetwork()
	clock := &fakeClock{now: time.Unix(5000, 0)}
	serverAddress := netip.MustParseAddrPort("127.0.0.1:10041")
	clientAddress := netip.MustParseAddrPort("127.0.0.1:10042")

	server := newTestHost(t, network, serverAddress, clock, HostConfig{
		PeerCount:    1,
		ChannelLimit: 1,
		RandomSeed:   9,
	})
	client := newTestHost(t, network, clientAddress, clock, HostConfig{
		PeerCount:    1,
		ChannelLimit: 1,
		RandomSeed:   10,
	})

	var clientPeer *Peer
	connectTestHosts(t, client, &clientPeer, server, serverAddress)

	payload := []byte("original")
	packet := NewPacket(payload, PacketReliable)
	payload[0] = 'X'

	err := clientPeer.Send(0, packet)
	if err != nil {
		t.Fatalf("Send() error = %v", err)
	}
	packet.Data[1] = 'Y'

	serviceEvent(t, client)
	event, ok := serviceEvent(t, server)
	if !ok || event.Type != EventReceive {
		t.Fatalf("server event = %#v, %v; want receive", event, ok)
	}
	if string(event.Packet.Data) != "original" {
		t.Fatalf("payload = %q, want %q", event.Packet.Data, "original")
	}
}
