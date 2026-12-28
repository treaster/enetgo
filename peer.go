package enetgo

import (
	"container/list"
	"time"
)

type peerState uint8

const (
	peerStateDisconnected peerState = iota
	peerStateConnecting
	peerStateAcknowledgingConnect
	peerStateConnectionPending
	peerStateConnectionSucceeded
	peerStateConnected
	peerStateDisconnectLater
	peerStateDisconnecting
	peerStateAcknowledgingDisconnect
	peerStateZombie
)

// PeerState is the public connection state of a peer.
type PeerState uint8

const (
	PeerDisconnected PeerState = iota
	PeerConnecting
	PeerAcknowledgingConnect
	PeerConnectionPending
	PeerConnectionSucceeded
	PeerConnected
	PeerDisconnectLater
	PeerDisconnecting
	PeerAcknowledgingDisconnect
	PeerZombie
)

type channelState struct {
	outgoingReliableSequence           uint16
	outgoingUnreliableSequence         uint16
	incomingReliableSequence           uint16
	incomingUnreliableSequence         uint16
	incomingUnreliableReliableSequence uint16
	usedReliableWindows                uint16
	reliableWindows                    [peerReliableWindows]uint16
	incomingReliable                   map[uint16]*incomingCommand
	incomingReliableFragments          map[fragmentKey]*incomingCommand
	incomingUnreliableFragments        map[fragmentKey]*incomingCommand
}

type acknowledgement struct {
	sentTime uint32
	command  wireCommand
}

type outgoingCommand struct {
	command            wireCommand
	packet             *Packet
	fragmentOffset     int
	fragmentLength     int
	reliableSequence   uint16
	unreliableSequence uint16
	sentTime           uint32
	roundTripTimeout   uint32
	queueTime          uint32
	sendAttempts       uint16
}

type incomingCommand struct {
	command            wireCommand
	unreliableSequence uint16
	packet             *Packet
	fragmentCount      uint32
	fragmentsRemaining uint32
	fragments          []bool
}

// Peer is one remote endpoint known to a Host.
type Peer struct {
	host *Host

	incomingPeerID    uint16
	outgoingPeerID    uint16
	connectID         uint32
	outgoingSessionID uint8
	incomingSessionID uint8
	address           Address
	state             peerState
	channels          []channelState

	incomingBandwidth              uint32
	outgoingBandwidth              uint32
	incomingBandwidthThrottleEpoch uint32
	outgoingBandwidthThrottleEpoch uint32
	incomingDataTotal              uint32
	outgoingDataTotal              uint32
	lastSendTime                   uint32
	lastReceiveTime                uint32
	nextTimeout                    uint32
	earliestTimeout                uint32
	packetLossEpoch                uint32
	packetsSent                    uint32
	packetsLost                    uint32
	packetLoss                     uint32
	packetLossVariance             uint32
	packetThrottle                 uint32
	packetThrottleLimit            uint32
	packetThrottleCounter          uint32
	packetThrottleEpoch            uint32
	packetThrottleAcceleration     uint32
	packetThrottleDeceleration     uint32
	packetThrottleInterval         uint32
	pingInterval                   uint32
	timeoutLimit                   uint32
	timeoutMinimum                 uint32
	timeoutMaximum                 uint32
	lastRoundTripTime              uint32
	lowestRoundTripTime            uint32
	lastRoundTripTimeVariance      uint32
	highestRoundTripTimeVariance   uint32
	roundTripTime                  uint32
	roundTripTimeVariance          uint32
	mtu                            uint32
	windowSize                     uint32
	reliableDataInTransit          uint32
	outgoingReliableSequence       uint16
	acknowledgements               list.List
	sentReliableCommands           list.List
	outgoingCommands               list.List
	outgoingSendReliableCommands   list.List
	dispatchedCommands             list.List
	needsDispatch                  bool
	continueSending                bool
	incomingUnsequencedGroup       uint16
	outgoingUnsequencedGroup       uint16
	unsequencedWindow              [peerUnsequencedWindowSize / 32]uint32
	eventData                      uint32
	totalWaitingData               int

	// Data is application-owned peer state.
	Data any
}

// ID returns the peer's local slot ID.
func (p *Peer) ID() uint16 {
	return p.incomingPeerID
}

// Address returns the remote address.
func (p *Peer) Address() Address {
	return p.address
}

// State returns the current connection state.
func (p *Peer) State() PeerState {
	return PeerState(p.state)
}

// RoundTripTime returns the estimated round-trip time in milliseconds.
func (p *Peer) RoundTripTime() uint32 {
	return p.roundTripTime
}

// PacketLoss returns the estimated packet loss ratio, scaled by 65536.
func (p *Peer) PacketLoss() uint32 {
	return p.packetLoss
}

// Send queues a copy of packet for delivery on channelID.
func (p *Peer) Send(channelID uint8, packet *Packet) error {
	return p.host.sendPacket(p, channelID, packet)
}

// Disconnect requests a protocol-level disconnect. Queued packets are
// discarded; use DisconnectLater to flush them first.
func (p *Peer) Disconnect(data uint32) {
	if p.state == peerStateDisconnecting ||
		p.state == peerStateDisconnected ||
		p.state == peerStateAcknowledgingDisconnect ||
		p.state == peerStateZombie {
		return
	}

	p.host.resetPeerQueues(p)

	command := wireCommand{
		command:   uint8(commandDisconnect),
		channelID: 0xFF,
		data:      data,
	}

	if p.state == peerStateConnected || p.state == peerStateDisconnectLater {
		command.command |= protocolCommandFlagAcknowledge
	} else {
		command.command |= protocolCommandFlagUnsequenced
	}

	p.host.queueOutgoingCommand(p, &command, nil, 0, 0)

	if p.state == peerStateConnected || p.state == peerStateDisconnectLater {
		p.host.changePeerState(p, peerStateDisconnecting)
	} else {
		_ = p.host.Flush()
		p.host.resetPeer(p)
	}
}

// DisconnectNow sends a best-effort disconnect notification, discards queued
// packets, and immediately resets the peer.
func (p *Peer) DisconnectNow(data uint32) {
	if p.state == peerStateDisconnected {
		return
	}

	if p.state != peerStateZombie && p.state != peerStateDisconnecting {
		p.host.resetPeerQueues(p)

		command := wireCommand{
			command:   uint8(commandDisconnect) | protocolCommandFlagUnsequenced,
			channelID: 0xFF,
			data:      data,
		}
		p.host.queueOutgoingCommand(p, &command, nil, 0, 0)
		_ = p.host.Flush()
	}

	p.host.resetPeer(p)
}

// DisconnectLater requests a disconnect after queued packets have been sent
// and acknowledged.
func (p *Peer) DisconnectLater(data uint32) {
	if (p.state == peerStateConnected || p.state == peerStateDisconnectLater) && p.hasOutgoingCommands() {
		p.state = peerStateDisconnectLater
		p.eventData = data
		return
	}

	p.Disconnect(data)
}

// Ping sends an immediate ping and updates the round-trip estimate when its
// acknowledgement arrives.
func (p *Peer) Ping() {
	if p.state != peerStateConnected {
		return
	}

	command := wireCommand{
		command:   uint8(commandPing) | protocolCommandFlagAcknowledge,
		channelID: 0xFF,
	}
	p.host.queueOutgoingCommand(p, &command, nil, 0, 0)
}

// PingInterval sets the automatic ping interval. Zero restores the default.
func (p *Peer) PingInterval(interval time.Duration) {
	milliseconds := uint32(interval / time.Millisecond)
	if milliseconds == 0 {
		milliseconds = peerPingInterval
	}
	p.pingInterval = milliseconds
}

// Timeout configures the peer timeout parameters. Zero values restore the
// corresponding defaults.
func (p *Peer) Timeout(limit uint32, minimum time.Duration, maximum time.Duration) {
	if limit == 0 {
		limit = peerTimeoutLimit
	}
	minimumMilliseconds := uint32(minimum / time.Millisecond)
	if minimumMilliseconds == 0 {
		minimumMilliseconds = peerTimeoutMinimum
	}
	maximumMilliseconds := uint32(maximum / time.Millisecond)
	if maximumMilliseconds == 0 {
		maximumMilliseconds = peerTimeoutMaximum
	}

	p.timeoutLimit = limit
	p.timeoutMinimum = minimumMilliseconds
	p.timeoutMaximum = maximumMilliseconds
}

// ConfigureThrottle updates the peer's unreliable-packet throttle parameters.
func (p *Peer) ConfigureThrottle(interval time.Duration, acceleration uint32, deceleration uint32) {
	milliseconds := uint32(interval / time.Millisecond)
	if milliseconds == 0 {
		milliseconds = peerPacketThrottleInterval
	}

	p.packetThrottleInterval = milliseconds
	p.packetThrottleAcceleration = acceleration
	p.packetThrottleDeceleration = deceleration

	command := wireCommand{
		command:              uint8(commandThrottleConfigure) | protocolCommandFlagAcknowledge,
		channelID:            0xFF,
		throttleInterval:     milliseconds,
		throttleAcceleration: acceleration,
		throttleDeceleration: deceleration,
	}
	p.host.queueOutgoingCommand(p, &command, nil, 0, 0)
}

func (p *Peer) hasOutgoingCommands() bool {
	return p.outgoingCommands.Len() > 0 ||
		p.outgoingSendReliableCommands.Len() > 0 ||
		p.sentReliableCommands.Len() > 0
}

func (h *Host) resetPeer(peer *Peer) {
	h.onDisconnect(peer)

	peer.outgoingPeerID = protocolMaximumPeerID
	peer.connectID = 0
	peer.state = peerStateDisconnected
	peer.incomingBandwidth = 0
	peer.outgoingBandwidth = 0
	peer.incomingBandwidthThrottleEpoch = 0
	peer.outgoingBandwidthThrottleEpoch = 0
	peer.incomingDataTotal = 0
	peer.outgoingDataTotal = 0
	peer.lastSendTime = 0
	peer.lastReceiveTime = 0
	peer.nextTimeout = 0
	peer.earliestTimeout = 0
	peer.packetLossEpoch = 0
	peer.packetsSent = 0
	peer.packetsLost = 0
	peer.packetLoss = 0
	peer.packetLossVariance = 0
	peer.packetThrottle = peerDefaultPacketThrottle
	peer.packetThrottleLimit = peerPacketThrottleScale
	peer.packetThrottleCounter = 0
	peer.packetThrottleEpoch = 0
	peer.packetThrottleAcceleration = peerPacketThrottleAcceleration
	peer.packetThrottleDeceleration = peerPacketThrottleDeceleration
	peer.packetThrottleInterval = peerPacketThrottleInterval
	peer.pingInterval = peerPingInterval
	peer.timeoutLimit = peerTimeoutLimit
	peer.timeoutMinimum = peerTimeoutMinimum
	peer.timeoutMaximum = peerTimeoutMaximum
	peer.lastRoundTripTime = peerDefaultRoundTripTime
	peer.lowestRoundTripTime = peerDefaultRoundTripTime
	peer.lastRoundTripTimeVariance = 0
	peer.highestRoundTripTimeVariance = 0
	peer.roundTripTime = peerDefaultRoundTripTime
	peer.roundTripTimeVariance = 0
	peer.mtu = h.mtu
	peer.reliableDataInTransit = 0
	peer.outgoingReliableSequence = 0
	peer.incomingUnsequencedGroup = 0
	peer.outgoingUnsequencedGroup = 0
	peer.eventData = 0
	peer.totalWaitingData = 0
	peer.needsDispatch = false
	peer.continueSending = false

	for index := range peer.unsequencedWindow {
		peer.unsequencedWindow[index] = 0
	}

	h.resetPeerQueues(peer)
}

func (h *Host) resetPeerQueues(peer *Peer) {
	peer.acknowledgements.Init()
	peer.sentReliableCommands.Init()
	peer.outgoingCommands.Init()
	peer.outgoingSendReliableCommands.Init()
	peer.dispatchedCommands.Init()

	peer.channels = nil
	peer.needsDispatch = false
}

func (h *Host) onConnect(peer *Peer) {
	if peer.state != peerStateConnected && peer.state != peerStateDisconnectLater {
		if peer.incomingBandwidth != 0 {
			h.bandwidthLimitedPeers++
		}
		h.connectedPeers++
	}
}

func (h *Host) onDisconnect(peer *Peer) {
	if peer.state == peerStateConnected || peer.state == peerStateDisconnectLater {
		if peer.incomingBandwidth != 0 {
			h.bandwidthLimitedPeers--
		}
		h.connectedPeers--
	}
}

func (h *Host) changePeerState(peer *Peer, state peerState) {
	if state == peerStateConnected || state == peerStateDisconnectLater {
		h.onConnect(peer)
	} else {
		h.onDisconnect(peer)
	}
	peer.state = state
}

func (h *Host) dispatchPeerState(peer *Peer, state peerState) {
	h.changePeerState(peer, state)
	h.enqueueDispatch(peer)
}

func (h *Host) enqueueDispatch(peer *Peer) {
	if peer.needsDispatch {
		return
	}
	peer.needsDispatch = true
	h.dispatchQueue = append(h.dispatchQueue, peer)
}

func (h *Host) sendPacket(peer *Peer, channelID uint8, packet *Packet) error {
	if peer.state != peerStateConnected {
		return ErrPeerNotConnected
	}
	if int(channelID) >= len(peer.channels) {
		return ErrInvalidChannel
	}
	if packet == nil {
		return ErrInvalidPacket
	}
	if len(packet.Data) > h.maximumPacketSize {
		return ErrPacketTooLarge
	}

	packetCopy := packet.clone()
	channel := &peer.channels[channelID]
	fragmentLength := int(peer.mtu) - protocolHeaderSize - commandSize(uint8(commandSendFragment))
	if h.checksum != nil {
		fragmentLength -= 4
	}

	if len(packetCopy.Data) > fragmentLength {
		return h.sendFragmented(peer, channelID, channel, packetCopy, fragmentLength)
	}

	command := wireCommand{
		channelID: channelID,
	}

	if packetCopy.Flags&(PacketReliable|PacketUnsequenced) == PacketUnsequenced {
		command.command = uint8(commandSendUnsequenced) | protocolCommandFlagUnsequenced
		command.dataLength = uint16(len(packetCopy.Data))
	} else if packetCopy.Flags&PacketReliable != 0 || channel.outgoingUnreliableSequence >= 0xFFFF {
		command.command = uint8(commandSendReliable) | protocolCommandFlagAcknowledge
		command.dataLength = uint16(len(packetCopy.Data))
	} else {
		command.command = uint8(commandSendUnreliable)
		command.dataLength = uint16(len(packetCopy.Data))
	}

	queued := h.queueOutgoingCommand(peer, &command, packetCopy, 0, len(packetCopy.Data))
	if queued == nil {
		return ErrPacketTooLarge
	}
	return nil
}

func (h *Host) sendFragmented(peer *Peer, channelID uint8, channel *channelState, packet *Packet, fragmentLength int) error {
	if fragmentLength <= 0 {
		return ErrPacketTooLarge
	}

	fragmentCount := (len(packet.Data) + fragmentLength - 1) / fragmentLength
	if fragmentCount > protocolMaximumFragmentCount {
		return ErrPacketTooLarge
	}

	commandNumber := uint8(commandSendFragment) | protocolCommandFlagAcknowledge
	startSequenceNumber := channel.outgoingReliableSequence + 1

	if packet.Flags&(PacketReliable|PacketUnreliableFragment) == PacketUnreliableFragment &&
		channel.outgoingUnreliableSequence < 0xFFFF {
		commandNumber = uint8(commandSendUnreliableFragment)
		startSequenceNumber = channel.outgoingUnreliableSequence + 1
	}

	for fragmentNumber := 0; fragmentNumber < fragmentCount; fragmentNumber++ {
		fragmentOffset := fragmentNumber * fragmentLength
		currentLength := fragmentLength
		if fragmentOffset+currentLength > len(packet.Data) {
			currentLength = len(packet.Data) - fragmentOffset
		}

		command := wireCommand{
			command:             commandNumber,
			channelID:           channelID,
			startSequenceNumber: startSequenceNumber,
			dataLength:          uint16(currentLength),
			fragmentCount:       uint32(fragmentCount),
			fragmentNumber:      uint32(fragmentNumber),
			totalLength:         uint32(len(packet.Data)),
			fragmentOffset:      uint32(fragmentOffset),
		}
		h.queueOutgoingCommand(peer, &command, packet, fragmentOffset, currentLength)
	}

	return nil
}

func (h *Host) queueOutgoingCommand(peer *Peer, command *wireCommand, packet *Packet, offset int, length int) *outgoingCommand {
	outgoing := &outgoingCommand{
		command:        *command,
		packet:         packet,
		fragmentOffset: offset,
		fragmentLength: length,
	}

	h.setupOutgoingCommand(peer, outgoing)
	return outgoing
}

func (h *Host) setupOutgoingCommand(peer *Peer, outgoing *outgoingCommand) {
	command := &outgoing.command
	hostCommandSize := commandSize(command.command)
	peer.outgoingDataTotal += uint32(hostCommandSize + outgoing.fragmentLength)

	if command.channelID == 0xFF {
		peer.outgoingReliableSequence++
		outgoing.reliableSequence = peer.outgoingReliableSequence
		outgoing.unreliableSequence = 0
	} else {
		channel := &peer.channels[command.channelID]
		if command.command&protocolCommandFlagAcknowledge != 0 {
			channel.outgoingReliableSequence++
			channel.outgoingUnreliableSequence = 0
			outgoing.reliableSequence = channel.outgoingReliableSequence
			outgoing.unreliableSequence = 0
		} else if command.command&protocolCommandFlagUnsequenced != 0 {
			peer.outgoingUnsequencedGroup++
			outgoing.reliableSequence = 0
			outgoing.unreliableSequence = 0
		} else {
			if outgoing.fragmentOffset == 0 {
				channel.outgoingUnreliableSequence++
			}
			outgoing.reliableSequence = channel.outgoingReliableSequence
			outgoing.unreliableSequence = channel.outgoingUnreliableSequence
		}
	}

	outgoing.sendAttempts = 0
	outgoing.sentTime = 0
	outgoing.roundTripTimeout = 0
	h.totalQueued++
	outgoing.queueTime = h.totalQueued

	command.reliableSequence = outgoing.reliableSequence

	switch protocolCommandNumber(command.command & protocolCommandMask) {
	case commandSendUnreliable:
		command.unreliableSequence = outgoing.unreliableSequence
	case commandSendUnsequenced:
		command.unreliableSequence = peer.outgoingUnsequencedGroup
	default:
	}

	if command.command&protocolCommandFlagAcknowledge != 0 && outgoing.packet != nil {
		peer.outgoingSendReliableCommands.PushBack(outgoing)
	} else {
		peer.outgoingCommands.PushBack(outgoing)
	}
}

func (h *Host) queueAcknowledgement(peer *Peer, command *wireCommand, sentTime uint32) *acknowledgement {
	if command.channelID < uint8(len(peer.channels)) {
		channel := &peer.channels[command.channelID]
		reliableWindow := command.reliableSequence / peerReliableWindowSize
		currentWindow := channel.incomingReliableSequence / peerReliableWindowSize

		if command.reliableSequence < channel.incomingReliableSequence {
			reliableWindow += peerReliableWindows
		}
		if reliableWindow >= currentWindow+peerFreeReliableWindows-1 &&
			reliableWindow <= currentWindow+peerFreeReliableWindows {
			return nil
		}
	}

	acknowledgement := &acknowledgement{
		sentTime: sentTime,
		command:  *command,
	}
	peer.outgoingDataTotal += 8
	peer.acknowledgements.PushBack(acknowledgement)
	return acknowledgement
}
