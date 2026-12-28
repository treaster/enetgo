package enetgo

import (
	"net/netip"
	"testing"
	"time"
)

func TestDuplicateDatagramsAreDeliveredOnce(t *testing.T) {
	tests := []struct {
		name  string
		flags PacketFlags
	}{
		{name: "reliable", flags: PacketReliable},
		{name: "unsequenced", flags: PacketUnsequenced},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			network := newFakeNetwork()
			clock := &fakeClock{now: time.Unix(17000, 0)}
			serverAddress := netip.MustParseAddrPort("127.0.0.1:10141")
			clientAddress := netip.MustParseAddrPort("127.0.0.1:10142")

			server := newTestHost(t, network, serverAddress, clock, HostConfig{
				PeerCount:    1,
				ChannelLimit: 1,
				RandomSeed:   71,
			})
			client := newTestHost(t, network, clientAddress, clock, HostConfig{
				PeerCount:    1,
				ChannelLimit: 1,
				RandomSeed:   72,
			})

			var clientPeer *Peer
			connectTestHosts(t, client, &clientPeer, server, serverAddress)

			var captured fakeDatagram
			network.drop = func(from Address, to Address, data []byte) bool {
				if from == clientAddress && to == serverAddress {
					_, _, headerSize, _ := parseProtocolHeader(data)
					command, _, ok := parseCommand(data[headerSize:])
					if ok && command.dataLength > 0 {
						captured = fakeDatagram{
							address: from,
							data:    append([]byte(nil), data...),
						}
					}
					return true
				}
				return false
			}

			err := clientPeer.Send(0, NewPacket([]byte("only once"), test.flags))
			if err != nil {
				t.Fatalf("Send() error = %v", err)
			}
			serviceEvent(t, client)
			if len(captured.data) == 0 {
				t.Fatal("did not capture a data datagram")
			}

			network.drop = nil
			serverTransport := network.transports[serverAddress]
			serverTransport.inbound = append(serverTransport.inbound, captured, captured)

			event, ok := serviceEvent(t, server)
			if !ok || event.Type != EventReceive {
				t.Fatalf("first event = %#v, %v; want receive", event, ok)
			}
			_, ok = serviceEvent(t, server)
			if ok {
				t.Fatal("duplicate datagram produced a second event")
			}
		})
	}
}
