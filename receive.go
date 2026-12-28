package enet

import (
	"encoding/binary"
	"net/netip"
	"time"
)

const maxDatagramSize = protocolMaximumMTU + protocolHeaderSize + 4

func (h *Host) receiveIncomingCommands(event *Event, timeouts ...time.Duration) (bool, error) {
	hadPacket := false
	buffer := make([]byte, maxDatagramSize)

	for packetIndex := 0; packetIndex < 256; packetIndex++ {
		timeout := time.Duration(0)
		if packetIndex == 0 && len(timeouts) > 0 {
			timeout = timeouts[0]
		}

		count, address, ok, err := h.transport.ReadPacket(buffer, timeout)
		if err != nil {
			return hadPacket, err
		}
		if !ok {
			break
		}

		hadPacket = true
		h.totalReceivedData += uint64(count)
		h.totalReceivedPackets++
		h.handleDatagram(address, buffer[:count])
	}

	return hadPacket, nil
}

func (h *Host) handleDatagram(address Address, datagram []byte) {
	h.receivedAddress = address
	if h.intercept != nil && h.intercept(address, datagram) {
		return
	}
	if len(datagram) < 2 {
		return
	}

	headerPeerID, sentTime, headerSize, ok := parseProtocolHeader(datagram)
	if !ok {
		return
	}

	sessionID := uint8((headerPeerID & protocolHeaderSessionMask) >> protocolHeaderSessionShift)
	headerFlags := headerPeerID & protocolHeaderFlagMask
	peerID := headerPeerID &^ (protocolHeaderFlagMask | protocolHeaderSessionMask)

	var peer *Peer
	if peerID == protocolMaximumPeerID {
		peer = nil
	} else {
		if int(peerID) >= len(h.peers) {
			return
		}
		candidate := h.peers[peerID]
		if candidate.state == peerStateDisconnected || candidate.state == peerStateZombie {
			return
		}
		if candidate.address.IsValid() &&
			(candidate.address.Addr() != address.Addr() || candidate.address.Port() != address.Port()) &&
			candidate.address.Addr() != netIPv4Broadcast() {
			return
		}
		if candidate.outgoingPeerID < protocolMaximumPeerID && sessionID != candidate.incomingSessionID {
			return
		}
		peer = candidate
	}

	checksumSize := 0
	if h.checksum != nil {
		checksumSize = 4
	}
	if len(datagram) < headerSize+checksumSize {
		return
	}

	if h.checksum != nil {
		receivedChecksum := binary.BigEndian.Uint32(datagram[headerSize : headerSize+4])
		checksumInput := append([]byte(nil), datagram...)
		for index := headerSize; index < headerSize+4; index++ {
			checksumInput[index] = 0
		}
		connectID := uint32(0)
		if peer != nil {
			connectID = peer.connectID
		}
		if h.checksum(connectID, checksumInput) != receivedChecksum {
			return
		}
	}

	payload := datagram[headerSize+checksumSize:]
	if headerFlags&protocolHeaderFlagCompressed != 0 {
		if h.compressor == nil {
			return
		}
		decompressed, err := h.compressor.Decompress(payload)
		if err != nil || len(decompressed) == 0 {
			return
		}
		payload = decompressed
	}

	if peer != nil {
		peer.address = address
		peer.incomingDataTotal += uint32(len(datagram))
	}

	for offset := 0; offset < len(payload); {
		command, size, ok := parseCommand(payload[offset:])
		if !ok {
			break
		}
		offset += size

		number := protocolCommandNumber(command.command & protocolCommandMask)
		if peer == nil && number != commandConnect {
			break
		}

		ackCommand := command
		commandOK := true

		switch number {
		case commandAcknowledge:
			commandOK = h.handleAcknowledge(peer, &command)
		case commandConnect:
			if peer != nil {
				commandOK = false
				break
			}
			peer = h.handleConnect(&command)
			commandOK = peer != nil
		case commandVerifyConnect:
			commandOK = h.handleVerifyConnect(peer, &command)
		case commandDisconnect:
			commandOK = h.handleDisconnect(peer, &command)
		case commandPing:
			commandOK = h.handlePing(peer)
		case commandSendReliable:
			commandOK = h.handleSendReliable(peer, &command, payload[offset:])
			offset += int(command.dataLength)
		case commandSendUnreliable:
			commandOK = h.handleSendUnreliable(peer, &command, payload[offset:])
			offset += int(command.dataLength)
		case commandSendUnsequenced:
			commandOK = h.handleSendUnsequenced(peer, &command, payload[offset:])
			offset += int(command.dataLength)
		case commandSendFragment:
			commandOK = h.handleSendFragment(peer, &command, payload[offset:])
			offset += int(command.dataLength)
		case commandSendUnreliableFragment:
			commandOK = h.handleSendUnreliableFragment(peer, &command, payload[offset:])
			offset += int(command.dataLength)
		case commandBandwidthLimit:
			commandOK = h.handleBandwidthLimit(peer, &command)
		case commandThrottleConfigure:
			commandOK = h.handleThrottleConfigure(peer, &command)
		default:
			commandOK = false
		}

		if !commandOK {
			break
		}

		if peer != nil && command.command&protocolCommandFlagAcknowledge != 0 {
			if headerFlags&protocolHeaderFlagSentTime == 0 {
				break
			}

			switch peer.state {
			case peerStateDisconnecting, peerStateAcknowledgingConnect, peerStateDisconnected, peerStateZombie:
			case peerStateAcknowledgingDisconnect:
				if number == commandDisconnect {
					h.queueAcknowledgement(peer, &ackCommand, uint32(sentTime))
				}
			default:
				h.queueAcknowledgement(peer, &ackCommand, uint32(sentTime))
			}
		}
	}
}

func (h *Host) handleConnect(command *wireCommand) *Peer {
	channelCount := int(command.channelCount)
	if channelCount < protocolMinimumChannelCount || channelCount > protocolMaximumChannelCount {
		return nil
	}

	var peer *Peer
	duplicatePeers := 0
	for _, candidate := range h.peers {
		if candidate.state == peerStateDisconnected {
			if peer == nil {
				peer = candidate
			}
			continue
		}

		if candidate.state != peerStateConnecting && candidate.address.Addr() == h.receivedAddress.Addr() {
			if candidate.address.Port() == h.receivedAddress.Port() && candidate.connectID == command.connectID {
				return nil
			}
			duplicatePeers++
		}
	}

	if peer == nil || duplicatePeers >= h.duplicatePeers {
		return nil
	}

	if channelCount > h.channelLimit {
		channelCount = h.channelLimit
	}

	h.initializeChannels(peer, channelCount)
	peer.state = peerStateAcknowledgingConnect
	peer.connectID = command.connectID
	peer.address = h.receivedAddress
	peer.mtu = h.mtu
	peer.outgoingPeerID = command.outgoingPeerID
	peer.incomingBandwidth = command.incomingBandwidth
	peer.outgoingBandwidth = command.outgoingBandwidth
	peer.packetThrottleInterval = command.throttleInterval
	peer.packetThrottleAcceleration = command.throttleAcceleration
	peer.packetThrottleDeceleration = command.throttleDeceleration
	peer.eventData = command.data

	incomingSessionID := command.incomingSessionID
	if incomingSessionID == 0xFF {
		incomingSessionID = peer.outgoingSessionID
	}
	incomingSessionID = (incomingSessionID + 1) & 0x03
	if incomingSessionID == peer.outgoingSessionID {
		incomingSessionID = (incomingSessionID + 1) & 0x03
	}
	peer.outgoingSessionID = incomingSessionID

	outgoingSessionID := command.outgoingSessionID
	if outgoingSessionID == 0xFF {
		outgoingSessionID = peer.incomingSessionID
	}
	outgoingSessionID = (outgoingSessionID + 1) & 0x03
	if outgoingSessionID == peer.incomingSessionID {
		outgoingSessionID = (outgoingSessionID + 1) & 0x03
	}
	peer.incomingSessionID = outgoingSessionID

	mtu := command.mtu
	if mtu < protocolMinimumMTU {
		mtu = protocolMinimumMTU
	}
	if mtu > protocolMaximumMTU {
		mtu = protocolMaximumMTU
	}
	if mtu < peer.mtu {
		peer.mtu = mtu
	}

	if h.outgoingBandwidth == 0 && peer.incomingBandwidth == 0 {
		peer.windowSize = protocolMaximumWindowSize
	} else if h.outgoingBandwidth == 0 || peer.incomingBandwidth == 0 {
		peer.windowSize = maxUint32(h.outgoingBandwidth, peer.incomingBandwidth) / peerWindowSizeScale * protocolMinimumWindowSize
	} else {
		peer.windowSize = minUint32(h.outgoingBandwidth, peer.incomingBandwidth) / peerWindowSizeScale * protocolMinimumWindowSize
	}
	peer.windowSize = clampWindow(peer.windowSize)

	verifyWindowSize := uint32(protocolMaximumWindowSize)
	if h.incomingBandwidth != 0 {
		verifyWindowSize = (h.incomingBandwidth / peerWindowSizeScale) * protocolMinimumWindowSize
	}
	if verifyWindowSize > command.windowSize {
		verifyWindowSize = command.windowSize
	}
	verifyWindowSize = clampWindow(verifyWindowSize)

	verify := wireCommand{
		command:              uint8(commandVerifyConnect) | protocolCommandFlagAcknowledge,
		channelID:            0xFF,
		outgoingPeerID:       peer.incomingPeerID,
		incomingSessionID:    incomingSessionID,
		outgoingSessionID:    outgoingSessionID,
		mtu:                  peer.mtu,
		windowSize:           verifyWindowSize,
		channelCount:         uint32(channelCount),
		incomingBandwidth:    h.incomingBandwidth,
		outgoingBandwidth:    h.outgoingBandwidth,
		throttleInterval:     peer.packetThrottleInterval,
		throttleAcceleration: peer.packetThrottleAcceleration,
		throttleDeceleration: peer.packetThrottleDeceleration,
		connectID:            peer.connectID,
	}
	h.queueOutgoingCommand(peer, &verify, nil, 0, 0)

	return peer
}

func (h *Host) handleVerifyConnect(peer *Peer, command *wireCommand) bool {
	if peer == nil {
		return false
	}
	if peer.state != peerStateConnecting {
		return true
	}

	channelCount := int(command.channelCount)
	if channelCount < protocolMinimumChannelCount ||
		channelCount > protocolMaximumChannelCount ||
		command.throttleInterval != peer.packetThrottleInterval ||
		command.throttleAcceleration != peer.packetThrottleAcceleration ||
		command.throttleDeceleration != peer.packetThrottleDeceleration ||
		command.connectID != peer.connectID {
		peer.eventData = 0
		h.dispatchPeerState(peer, peerStateZombie)
		return false
	}

	h.removeSentReliableCommand(peer, 1, 0xFF)

	if channelCount < len(peer.channels) {
		peer.channels = peer.channels[:channelCount]
	}

	peer.outgoingPeerID = command.outgoingPeerID
	peer.incomingSessionID = command.incomingSessionID
	peer.outgoingSessionID = command.outgoingSessionID

	mtu := command.mtu
	if mtu < protocolMinimumMTU {
		mtu = protocolMinimumMTU
	}
	if mtu > protocolMaximumMTU {
		mtu = protocolMaximumMTU
	}
	if mtu < peer.mtu {
		peer.mtu = mtu
	}

	if command.windowSize > peer.windowSize {
		peer.windowSize = clampWindow(command.windowSize)
	}
	peer.incomingBandwidth = command.incomingBandwidth
	peer.outgoingBandwidth = command.outgoingBandwidth

	h.notifyConnect(peer)
	return true
}

func (h *Host) handleAcknowledge(peer *Peer, command *wireCommand) bool {
	if peer == nil {
		return false
	}
	if peer.state == peerStateDisconnected || peer.state == peerStateZombie {
		return true
	}

	receivedSentTime := uint32(command.receivedSentTime) | (h.serviceTime & 0xFFFF0000)
	if receivedSentTime&0x8000 > h.serviceTime&0x8000 {
		receivedSentTime -= 0x10000
	}
	if timeLess(h.serviceTime, receivedSentTime) {
		return true
	}

	roundTripTime := timeDifference(h.serviceTime, receivedSentTime)
	if roundTripTime < 1 {
		roundTripTime = 1
	}

	if peer.lastReceiveTime > 0 {
		h.throttlePeer(peer, roundTripTime)

		peer.roundTripTimeVariance -= peer.roundTripTimeVariance / 4
		if roundTripTime >= peer.roundTripTime {
			difference := roundTripTime - peer.roundTripTime
			peer.roundTripTimeVariance += difference / 4
			peer.roundTripTime += difference / 8
		} else {
			difference := peer.roundTripTime - roundTripTime
			peer.roundTripTimeVariance += difference / 4
			peer.roundTripTime -= difference / 8
		}
	} else {
		peer.roundTripTime = roundTripTime
		peer.roundTripTimeVariance = (roundTripTime + 1) / 2
	}

	if peer.roundTripTime < peer.lowestRoundTripTime {
		peer.lowestRoundTripTime = peer.roundTripTime
	}
	if peer.roundTripTimeVariance > peer.highestRoundTripTimeVariance {
		peer.highestRoundTripTimeVariance = peer.roundTripTimeVariance
	}

	if peer.packetThrottleEpoch == 0 ||
		timeDifference(h.serviceTime, peer.packetThrottleEpoch) >= peer.packetThrottleInterval {
		peer.lastRoundTripTime = peer.lowestRoundTripTime
		peer.lastRoundTripTimeVariance = maxUint32(peer.highestRoundTripTimeVariance, 1)
		peer.lowestRoundTripTime = peer.roundTripTime
		peer.highestRoundTripTimeVariance = peer.roundTripTimeVariance
		peer.packetThrottleEpoch = h.serviceTime
	}

	peer.lastReceiveTime = maxUint32(h.serviceTime, 1)
	peer.earliestTimeout = 0

	commandNumber := h.removeSentReliableCommand(peer, command.receivedReliableSequence, command.channelID)

	switch peer.state {
	case peerStateAcknowledgingConnect:
		if commandNumber != commandVerifyConnect {
			return false
		}
		h.notifyConnect(peer)
	case peerStateDisconnecting:
		if commandNumber != commandDisconnect {
			return false
		}
		h.notifyDisconnect(peer, nil)
	case peerStateDisconnectLater:
		if !peer.hasOutgoingCommands() {
			peer.Disconnect(peer.eventData)
		}
	}

	return true
}

func (h *Host) handleDisconnect(peer *Peer, command *wireCommand) bool {
	if peer == nil {
		return false
	}
	if peer.state == peerStateDisconnected ||
		peer.state == peerStateZombie ||
		peer.state == peerStateAcknowledgingDisconnect {
		return true
	}

	h.resetPeerQueues(peer)

	switch peer.state {
	case peerStateConnectionSucceeded, peerStateDisconnecting, peerStateConnecting:
		h.dispatchPeerState(peer, peerStateZombie)
	case peerStateConnectionPending:
		h.recalculateBandwidthLimits = true
		h.resetPeer(peer)
	default:
		if peer.state != peerStateConnected && peer.state != peerStateDisconnectLater {
			h.resetPeer(peer)
		} else if command.command&protocolCommandFlagAcknowledge != 0 {
			h.changePeerState(peer, peerStateAcknowledgingDisconnect)
		} else {
			h.dispatchPeerState(peer, peerStateZombie)
		}
	}

	if peer.state != peerStateDisconnected {
		peer.eventData = command.data
	}
	return true
}

func (h *Host) handlePing(peer *Peer) bool {
	if peer == nil {
		return false
	}
	return peer.state == peerStateConnected || peer.state == peerStateDisconnectLater
}

func (h *Host) handleBandwidthLimit(peer *Peer, command *wireCommand) bool {
	if peer == nil {
		return false
	}
	if peer.state != peerStateConnected && peer.state != peerStateDisconnectLater {
		return false
	}

	if peer.incomingBandwidth != 0 {
		h.bandwidthLimitedPeers--
	}

	peer.incomingBandwidth = command.incomingBandwidth
	peer.outgoingBandwidth = command.outgoingBandwidth

	if peer.incomingBandwidth != 0 {
		h.bandwidthLimitedPeers++
	}

	if peer.incomingBandwidth == 0 && h.outgoingBandwidth == 0 {
		peer.windowSize = protocolMaximumWindowSize
	} else if peer.incomingBandwidth == 0 || h.outgoingBandwidth == 0 {
		peer.windowSize = maxUint32(peer.incomingBandwidth, h.outgoingBandwidth) / peerWindowSizeScale * protocolMinimumWindowSize
	} else {
		peer.windowSize = minUint32(peer.incomingBandwidth, h.outgoingBandwidth) / peerWindowSizeScale * protocolMinimumWindowSize
	}
	peer.windowSize = clampWindow(peer.windowSize)
	return true
}

func (h *Host) handleThrottleConfigure(peer *Peer, command *wireCommand) bool {
	if peer == nil {
		return false
	}
	if peer.state != peerStateConnected && peer.state != peerStateDisconnectLater {
		return false
	}

	peer.packetThrottleInterval = command.throttleInterval
	peer.packetThrottleAcceleration = command.throttleAcceleration
	peer.packetThrottleDeceleration = command.throttleDeceleration
	return true
}

func (h *Host) handleSendReliable(peer *Peer, command *wireCommand, data []byte) bool {
	if peer == nil || int(command.channelID) >= len(peer.channels) {
		return false
	}
	if peer.state != peerStateConnected && peer.state != peerStateDisconnectLater {
		return false
	}
	if int(command.dataLength) > len(data) || int(command.dataLength) > h.maximumPacketSize {
		return false
	}

	_, ok := h.queueIncomingCommand(peer, command, data[:command.dataLength], PacketReliable)
	return ok
}

func (h *Host) handleSendUnreliable(peer *Peer, command *wireCommand, data []byte) bool {
	if peer == nil || int(command.channelID) >= len(peer.channels) {
		return false
	}
	if peer.state != peerStateConnected && peer.state != peerStateDisconnectLater {
		return false
	}
	if int(command.dataLength) > len(data) || int(command.dataLength) > h.maximumPacketSize {
		return false
	}

	_, ok := h.queueIncomingCommand(peer, command, data[:command.dataLength], 0)
	return ok
}

func (h *Host) handleSendUnsequenced(peer *Peer, command *wireCommand, data []byte) bool {
	if peer == nil || int(command.channelID) >= len(peer.channels) {
		return false
	}
	if peer.state != peerStateConnected && peer.state != peerStateDisconnectLater {
		return false
	}
	if int(command.dataLength) > len(data) || int(command.dataLength) > h.maximumPacketSize {
		return false
	}

	_, ok := h.queueIncomingCommand(peer, command, data[:command.dataLength], 0)
	return ok
}

func (h *Host) handleSendFragment(peer *Peer, command *wireCommand, data []byte) bool {
	return h.handleFragment(peer, command, data, true)
}

func (h *Host) handleSendUnreliableFragment(peer *Peer, command *wireCommand, data []byte) bool {
	return h.handleFragment(peer, command, data, false)
}

func (h *Host) handleFragment(peer *Peer, command *wireCommand, data []byte, reliable bool) bool {
	if peer == nil || int(command.channelID) >= len(peer.channels) {
		return false
	}
	if peer.state != peerStateConnected && peer.state != peerStateDisconnectLater {
		return false
	}
	if command.dataLength <= 0 || int(command.dataLength) > len(data) {
		return false
	}
	if command.fragmentCount > protocolMaximumFragmentCount ||
		command.fragmentNumber >= command.fragmentCount ||
		command.totalLength > uint32(h.maximumPacketSize) ||
		command.totalLength < command.fragmentCount ||
		command.fragmentOffset >= command.totalLength ||
		uint32(command.dataLength) > command.totalLength-command.fragmentOffset {
		return false
	}

	fragmentCommand := *command
	if reliable {
		fragmentCommand.reliableSequence = command.startSequenceNumber
	}

	_, ok := h.queueIncomingFragment(peer, &fragmentCommand, data[:command.dataLength], reliable)
	return ok
}

func (h *Host) notifyConnect(peer *Peer) {
	h.recalculateBandwidthLimits = true
	if peer.state == peerStateConnecting {
		h.dispatchPeerState(peer, peerStateConnectionSucceeded)
	} else {
		h.dispatchPeerState(peer, peerStateConnectionPending)
	}
}

func (h *Host) throttlePeer(peer *Peer, roundTripTime uint32) {
	if peer.lastRoundTripTime <= peer.lastRoundTripTimeVariance {
		peer.packetThrottle = peer.packetThrottleLimit
		return
	}

	if roundTripTime <= peer.lastRoundTripTime {
		peer.packetThrottle += peer.packetThrottleAcceleration
		if peer.packetThrottle > peer.packetThrottleLimit {
			peer.packetThrottle = peer.packetThrottleLimit
		}
		return
	}

	if roundTripTime > peer.lastRoundTripTime+2*peer.lastRoundTripTimeVariance {
		if peer.packetThrottle > peer.packetThrottleDeceleration {
			peer.packetThrottle -= peer.packetThrottleDeceleration
		} else {
			peer.packetThrottle = 0
		}
	}
}

func netIPv4Broadcast() netip.Addr {
	return netip.AddrFrom4([4]byte{255, 255, 255, 255})
}

func minUint32(a uint32, b uint32) uint32 {
	if a < b {
		return a
	}
	return b
}

func maxUint32(a uint32, b uint32) uint32 {
	if a > b {
		return a
	}
	return b
}
