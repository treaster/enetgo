package enetgo

import "encoding/binary"

const (
	protocolMinimumMTU             = 576
	protocolMaximumMTU             = 4096
	protocolMaximumPacketCommands  = 32
	protocolMinimumWindowSize      = 4096
	protocolMaximumWindowSize      = 65536
	protocolMinimumChannelCount    = 1
	protocolMaximumChannelCount    = 255
	protocolMaximumPeerID          = 0x0FFF
	protocolMaximumFragmentCount   = 1024 * 1024
	protocolHeaderSize             = 4
	protocolCommandHeaderSize      = 4
	protocolHeaderFlagCompressed   = 1 << 14
	protocolHeaderFlagSentTime     = 1 << 15
	protocolHeaderFlagMask         = protocolHeaderFlagCompressed | protocolHeaderFlagSentTime
	protocolHeaderSessionMask      = 3 << 12
	protocolHeaderSessionShift     = 12
	protocolCommandFlagAcknowledge = 1 << 7
	protocolCommandFlagUnsequenced = 1 << 6
	protocolCommandMask            = 0x0F
)

type protocolCommandNumber uint8

const (
	commandNone protocolCommandNumber = iota
	commandAcknowledge
	commandConnect
	commandVerifyConnect
	commandDisconnect
	commandPing
	commandSendReliable
	commandSendUnreliable
	commandSendFragment
	commandSendUnsequenced
	commandBandwidthLimit
	commandThrottleConfigure
	commandSendUnreliableFragment
	commandCount
)

type wireCommand struct {
	command                  uint8
	channelID                uint8
	reliableSequence         uint16
	receivedReliableSequence uint16
	receivedSentTime         uint16
	outgoingPeerID           uint16
	incomingSessionID        uint8
	outgoingSessionID        uint8
	mtu                      uint32
	windowSize               uint32
	channelCount             uint32
	incomingBandwidth        uint32
	outgoingBandwidth        uint32
	throttleInterval         uint32
	throttleAcceleration     uint32
	throttleDeceleration     uint32
	connectID                uint32
	data                     uint32
	unreliableSequence       uint16
	dataLength               uint16
	startSequenceNumber      uint16
	fragmentCount            uint32
	fragmentNumber           uint32
	totalLength              uint32
	fragmentOffset           uint32
}

func commandSize(command uint8) int {
	switch protocolCommandNumber(command & protocolCommandMask) {
	case commandAcknowledge:
		return 8
	case commandConnect:
		return 48
	case commandVerifyConnect:
		return 44
	case commandDisconnect:
		return 8
	case commandPing:
		return 4
	case commandSendReliable:
		return 6
	case commandSendUnreliable:
		return 8
	case commandSendFragment:
		return 24
	case commandSendUnsequenced:
		return 8
	case commandBandwidthLimit:
		return 12
	case commandThrottleConfigure:
		return 16
	case commandSendUnreliableFragment:
		return 24
	default:
		return 0
	}
}

func marshalCommand(dst []byte, command *wireCommand) int {
	size := commandSize(command.command)
	if size == 0 || len(dst) < size {
		return 0
	}

	dst[0] = command.command
	dst[1] = command.channelID
	binary.BigEndian.PutUint16(dst[2:4], command.reliableSequence)

	switch protocolCommandNumber(command.command & protocolCommandMask) {
	case commandAcknowledge:
		binary.BigEndian.PutUint16(dst[4:6], command.receivedReliableSequence)
		binary.BigEndian.PutUint16(dst[6:8], command.receivedSentTime)
	case commandConnect:
		binary.BigEndian.PutUint16(dst[4:6], command.outgoingPeerID)
		dst[6] = command.incomingSessionID
		dst[7] = command.outgoingSessionID
		binary.BigEndian.PutUint32(dst[8:12], command.mtu)
		binary.BigEndian.PutUint32(dst[12:16], command.windowSize)
		binary.BigEndian.PutUint32(dst[16:20], command.channelCount)
		binary.BigEndian.PutUint32(dst[20:24], command.incomingBandwidth)
		binary.BigEndian.PutUint32(dst[24:28], command.outgoingBandwidth)
		binary.BigEndian.PutUint32(dst[28:32], command.throttleInterval)
		binary.BigEndian.PutUint32(dst[32:36], command.throttleAcceleration)
		binary.BigEndian.PutUint32(dst[36:40], command.throttleDeceleration)
		binary.BigEndian.PutUint32(dst[40:44], command.connectID)
		binary.BigEndian.PutUint32(dst[44:48], command.data)
	case commandVerifyConnect:
		binary.BigEndian.PutUint16(dst[4:6], command.outgoingPeerID)
		dst[6] = command.incomingSessionID
		dst[7] = command.outgoingSessionID
		binary.BigEndian.PutUint32(dst[8:12], command.mtu)
		binary.BigEndian.PutUint32(dst[12:16], command.windowSize)
		binary.BigEndian.PutUint32(dst[16:20], command.channelCount)
		binary.BigEndian.PutUint32(dst[20:24], command.incomingBandwidth)
		binary.BigEndian.PutUint32(dst[24:28], command.outgoingBandwidth)
		binary.BigEndian.PutUint32(dst[28:32], command.throttleInterval)
		binary.BigEndian.PutUint32(dst[32:36], command.throttleAcceleration)
		binary.BigEndian.PutUint32(dst[36:40], command.throttleDeceleration)
		binary.BigEndian.PutUint32(dst[40:44], command.connectID)
	case commandDisconnect:
		binary.BigEndian.PutUint32(dst[4:8], command.data)
	case commandPing:
	case commandSendReliable:
		binary.BigEndian.PutUint16(dst[4:6], command.dataLength)
	case commandSendUnreliable:
		binary.BigEndian.PutUint16(dst[4:6], command.unreliableSequence)
		binary.BigEndian.PutUint16(dst[6:8], command.dataLength)
	case commandSendFragment, commandSendUnreliableFragment:
		binary.BigEndian.PutUint16(dst[4:6], command.startSequenceNumber)
		binary.BigEndian.PutUint16(dst[6:8], command.dataLength)
		binary.BigEndian.PutUint32(dst[8:12], command.fragmentCount)
		binary.BigEndian.PutUint32(dst[12:16], command.fragmentNumber)
		binary.BigEndian.PutUint32(dst[16:20], command.totalLength)
		binary.BigEndian.PutUint32(dst[20:24], command.fragmentOffset)
	case commandSendUnsequenced:
		binary.BigEndian.PutUint16(dst[4:6], command.unreliableSequence)
		binary.BigEndian.PutUint16(dst[6:8], command.dataLength)
	case commandBandwidthLimit:
		binary.BigEndian.PutUint32(dst[4:8], command.incomingBandwidth)
		binary.BigEndian.PutUint32(dst[8:12], command.outgoingBandwidth)
	case commandThrottleConfigure:
		binary.BigEndian.PutUint32(dst[4:8], command.throttleInterval)
		binary.BigEndian.PutUint32(dst[8:12], command.throttleAcceleration)
		binary.BigEndian.PutUint32(dst[12:16], command.throttleDeceleration)
	default:
		return 0
	}

	return size
}

func parseCommand(src []byte) (wireCommand, int, bool) {
	command := wireCommand{}
	if len(src) < protocolCommandHeaderSize {
		return command, 0, false
	}

	command.command = src[0]
	command.channelID = src[1]
	command.reliableSequence = binary.BigEndian.Uint16(src[2:4])

	size := commandSize(command.command)
	if size == 0 || len(src) < size {
		return command, 0, false
	}

	switch protocolCommandNumber(command.command & protocolCommandMask) {
	case commandAcknowledge:
		command.receivedReliableSequence = binary.BigEndian.Uint16(src[4:6])
		command.receivedSentTime = binary.BigEndian.Uint16(src[6:8])
	case commandConnect:
		command.outgoingPeerID = binary.BigEndian.Uint16(src[4:6])
		command.incomingSessionID = src[6]
		command.outgoingSessionID = src[7]
		command.mtu = binary.BigEndian.Uint32(src[8:12])
		command.windowSize = binary.BigEndian.Uint32(src[12:16])
		command.channelCount = binary.BigEndian.Uint32(src[16:20])
		command.incomingBandwidth = binary.BigEndian.Uint32(src[20:24])
		command.outgoingBandwidth = binary.BigEndian.Uint32(src[24:28])
		command.throttleInterval = binary.BigEndian.Uint32(src[28:32])
		command.throttleAcceleration = binary.BigEndian.Uint32(src[32:36])
		command.throttleDeceleration = binary.BigEndian.Uint32(src[36:40])
		command.connectID = binary.BigEndian.Uint32(src[40:44])
		command.data = binary.BigEndian.Uint32(src[44:48])
	case commandVerifyConnect:
		command.outgoingPeerID = binary.BigEndian.Uint16(src[4:6])
		command.incomingSessionID = src[6]
		command.outgoingSessionID = src[7]
		command.mtu = binary.BigEndian.Uint32(src[8:12])
		command.windowSize = binary.BigEndian.Uint32(src[12:16])
		command.channelCount = binary.BigEndian.Uint32(src[16:20])
		command.incomingBandwidth = binary.BigEndian.Uint32(src[20:24])
		command.outgoingBandwidth = binary.BigEndian.Uint32(src[24:28])
		command.throttleInterval = binary.BigEndian.Uint32(src[28:32])
		command.throttleAcceleration = binary.BigEndian.Uint32(src[32:36])
		command.throttleDeceleration = binary.BigEndian.Uint32(src[36:40])
		command.connectID = binary.BigEndian.Uint32(src[40:44])
	case commandDisconnect:
		command.data = binary.BigEndian.Uint32(src[4:8])
	case commandPing:
	case commandSendReliable:
		command.dataLength = binary.BigEndian.Uint16(src[4:6])
	case commandSendUnreliable:
		command.unreliableSequence = binary.BigEndian.Uint16(src[4:6])
		command.dataLength = binary.BigEndian.Uint16(src[6:8])
	case commandSendFragment, commandSendUnreliableFragment:
		command.startSequenceNumber = binary.BigEndian.Uint16(src[4:6])
		command.dataLength = binary.BigEndian.Uint16(src[6:8])
		command.fragmentCount = binary.BigEndian.Uint32(src[8:12])
		command.fragmentNumber = binary.BigEndian.Uint32(src[12:16])
		command.totalLength = binary.BigEndian.Uint32(src[16:20])
		command.fragmentOffset = binary.BigEndian.Uint32(src[20:24])
	case commandSendUnsequenced:
		command.unreliableSequence = binary.BigEndian.Uint16(src[4:6])
		command.dataLength = binary.BigEndian.Uint16(src[6:8])
	case commandBandwidthLimit:
		command.incomingBandwidth = binary.BigEndian.Uint32(src[4:8])
		command.outgoingBandwidth = binary.BigEndian.Uint32(src[8:12])
	case commandThrottleConfigure:
		command.throttleInterval = binary.BigEndian.Uint32(src[4:8])
		command.throttleAcceleration = binary.BigEndian.Uint32(src[8:12])
		command.throttleDeceleration = binary.BigEndian.Uint32(src[12:16])
	default:
		return command, 0, false
	}

	return command, size, true
}

func parseProtocolHeader(src []byte) (uint16, uint16, int, bool) {
	if len(src) < 2 {
		return 0, 0, 0, false
	}

	peerID := binary.BigEndian.Uint16(src[0:2])
	headerSize := 2
	sentTime := uint16(0)
	if peerID&protocolHeaderFlagSentTime != 0 {
		if len(src) < protocolHeaderSize {
			return 0, 0, 0, false
		}
		sentTime = binary.BigEndian.Uint16(src[2:4])
		headerSize = protocolHeaderSize
	}

	return peerID, sentTime, headerSize, true
}
