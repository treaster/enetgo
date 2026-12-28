package enetgo

import (
	"bytes"
	"reflect"
	"testing"
)

func TestCommandRoundTrip(t *testing.T) {
	commands := []wireCommand{
		{
			command:                  uint8(commandAcknowledge),
			channelID:                2,
			reliableSequence:         10,
			receivedReliableSequence: 10,
			receivedSentTime:         1234,
		},
		{
			command:              uint8(commandConnect),
			channelID:            0xFF,
			reliableSequence:     1,
			outgoingPeerID:       7,
			incomingSessionID:    2,
			outgoingSessionID:    3,
			mtu:                  1400,
			windowSize:           65536,
			channelCount:         4,
			incomingBandwidth:    100000,
			outgoingBandwidth:    200000,
			throttleInterval:     5000,
			throttleAcceleration: 2,
			throttleDeceleration: 2,
			connectID:            0xDEADBEEF,
			data:                 42,
		},
		{
			command:              uint8(commandVerifyConnect),
			channelID:            0xFF,
			reliableSequence:     1,
			outgoingPeerID:       7,
			incomingSessionID:    2,
			outgoingSessionID:    3,
			mtu:                  1392,
			windowSize:           32768,
			channelCount:         4,
			incomingBandwidth:    100000,
			outgoingBandwidth:    200000,
			throttleInterval:     5000,
			throttleAcceleration: 2,
			throttleDeceleration: 2,
			connectID:            0xDEADBEEF,
		},
		{
			command:   uint8(commandDisconnect),
			channelID: 0xFF,
			data:      99,
		},
		{
			command:   uint8(commandPing),
			channelID: 0xFF,
		},
		{
			command:          uint8(commandSendReliable),
			channelID:        1,
			reliableSequence: 22,
			dataLength:       512,
		},
		{
			command:            uint8(commandSendUnreliable),
			channelID:          1,
			reliableSequence:   22,
			unreliableSequence: 21,
			dataLength:         511,
		},
		{
			command:             uint8(commandSendFragment),
			channelID:           3,
			reliableSequence:    30,
			startSequenceNumber: 30,
			dataLength:          1200,
			fragmentCount:       3,
			fragmentNumber:      1,
			totalLength:         3600,
			fragmentOffset:      1200,
		},
		{
			command:            uint8(commandSendUnsequenced),
			channelID:          2,
			unreliableSequence: 88,
			dataLength:         100,
		},
		{
			command:           uint8(commandBandwidthLimit),
			channelID:         0xFF,
			incomingBandwidth: 123456,
			outgoingBandwidth: 654321,
		},
		{
			command:              uint8(commandThrottleConfigure),
			channelID:            0xFF,
			throttleInterval:     1000,
			throttleAcceleration: 3,
			throttleDeceleration: 4,
		},
		{
			command:             uint8(commandSendUnreliableFragment),
			channelID:           3,
			reliableSequence:    30,
			startSequenceNumber: 30,
			dataLength:          1200,
			fragmentCount:       3,
			fragmentNumber:      1,
			totalLength:         3600,
			fragmentOffset:      1200,
		},
	}

	for _, original := range commands {
		size := commandSize(original.command)
		if size == 0 {
			t.Fatalf("command %d has no size", original.command)
		}

		buffer := bytes.Repeat([]byte{0xAA}, size+8)
		written := marshalCommand(buffer, &original)
		if written != size {
			t.Fatalf("command %d wrote %d bytes, want %d", original.command, written, size)
		}
		if !bytes.Equal(buffer[size:], bytes.Repeat([]byte{0xAA}, 8)) {
			t.Fatalf("command %d overwrote its destination", original.command)
		}

		parsed, parsedSize, ok := parseCommand(buffer[:size])
		if !ok {
			t.Fatalf("command %d did not parse", original.command)
		}
		if parsedSize != size {
			t.Fatalf("command %d parsed size %d, want %d", original.command, parsedSize, size)
		}
		if !reflect.DeepEqual(parsed, original) {
			t.Fatalf("command %d round trip mismatch:\n got: %#v\nwant: %#v", original.command, parsed, original)
		}
	}
}

func TestParseCommandRejectsTruncation(t *testing.T) {
	original := wireCommand{
		command:   uint8(commandConnect),
		channelID: 0xFF,
	}
	size := commandSize(original.command)
	buffer := make([]byte, size)
	marshalCommand(buffer, &original)

	for length := 0; length < size; length++ {
		_, _, ok := parseCommand(buffer[:length])
		if ok {
			t.Fatalf("parseCommand accepted %d bytes for a %d-byte command", length, size)
		}
	}
}

func TestParseProtocolHeader(t *testing.T) {
	withTime := []byte{0x92, 0x34, 0x56, 0x78}
	peerID, sentTime, size, ok := parseProtocolHeader(withTime)
	if !ok {
		t.Fatal("parseProtocolHeader rejected a complete header")
	}
	if peerID != 0x9234 || sentTime != 0x5678 || size != 4 {
		t.Fatalf("got peerID=%#x sentTime=%#x size=%d", peerID, sentTime, size)
	}

	withoutTime := []byte{0x12, 0x34}
	peerID, sentTime, size, ok = parseProtocolHeader(withoutTime)
	if !ok {
		t.Fatal("parseProtocolHeader rejected a short header")
	}
	if peerID != 0x1234 || sentTime != 0 || size != 2 {
		t.Fatalf("got peerID=%#x sentTime=%#x size=%d", peerID, sentTime, size)
	}

	_, _, _, ok = parseProtocolHeader([]byte{0x12})
	if ok {
		t.Fatal("parseProtocolHeader accepted a one-byte header")
	}
}
