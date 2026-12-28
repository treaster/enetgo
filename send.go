package enet

import "container/list"

func (h *Host) sendOutgoingCommands(event *Event, checkForTimeouts bool) (Event, bool, error) {
	for pass := 0; pass < 16; pass++ {
		continueSending := false

		for _, peer := range h.peers {
			if peer.state == peerStateDisconnected || peer.state == peerStateZombie {
				continue
			}
			if pass > 0 && !peer.continueSending {
				continue
			}
			peer.continueSending = false

			if peer.packetLossEpoch == 0 {
				peer.packetLossEpoch = h.serviceTime
			} else if timeDifference(h.serviceTime, peer.packetLossEpoch) >= peerPacketLossInterval && peer.packetsSent > 0 {
				packetLoss := peer.packetsLost * peerPacketLossScale / peer.packetsSent
				difference := packetLoss
				if difference > peer.packetLoss {
					difference -= peer.packetLoss
				} else {
					difference = peer.packetLoss - difference
				}
				peer.packetLossVariance = (peer.packetLossVariance*3 + difference) / 4
				peer.packetLoss = (peer.packetLoss*7 + packetLoss) / 8
				peer.packetLossEpoch = h.serviceTime
				peer.packetsSent = 0
				peer.packetsLost = 0
			}

			payload := make([]byte, 0, peer.mtu)
			hasSentTime := false
			commandCount := 0

			payload, commandCount, hasSentTime = h.appendAcknowledgements(peer, payload, commandCount, hasSentTime)

			if checkForTimeouts && peer.sentReliableCommands.Len() > 0 &&
				timeGreaterEqual(h.serviceTime, peer.nextTimeout) {
				timeoutEvent, ok := h.checkTimeouts(peer)
				if ok {
					return timeoutEvent, true, nil
				}
				if peer.state == peerStateZombie || peer.state == peerStateDisconnected {
					continue
				}
			}

			h.appendOutgoingCommands(peer, &payload, &commandCount, &hasSentTime)

			if commandCount == 0 &&
				peer.sentReliableCommands.Len() == 0 &&
				timeDifference(h.serviceTime, peer.lastReceiveTime) >= peer.pingInterval &&
				peer.mtu-uint32(len(payload)+protocolHeaderSize) >= uint32(commandSize(uint8(commandPing))) {
				h.queuePing(peer)
				h.appendOutgoingCommands(peer, &payload, &commandCount, &hasSentTime)
			}

			if commandCount == 0 {
				h.maybeFinishDisconnect(peer)
				if peer.continueSending {
					continueSending = true
				}
				continue
			}

			packet, err := h.buildDatagram(peer, payload, hasSentTime)
			if err != nil {
				return Event{}, false, err
			}
			if packet == nil {
				continue
			}

			err = h.transport.WritePacket(packet, peer.address)
			if err != nil {
				return Event{}, false, err
			}

			peer.lastSendTime = h.serviceTime
			h.totalSentData += uint64(len(packet))
			h.totalSentPackets++

			h.maybeFinishDisconnect(peer)

			if peer.continueSending {
				continueSending = true
			}
		}

		if !continueSending {
			break
		}
	}

	return Event{}, false, nil
}

func (h *Host) appendAcknowledgements(peer *Peer, payload []byte, commandCount int, hasSentTime bool) ([]byte, int, bool) {
	for element := peer.acknowledgements.Front(); element != nil && commandCount < protocolMaximumPacketCommands; {
		next := element.Next()
		acknowledgement := element.Value.(*acknowledgement)

		command := wireCommand{
			command:                  uint8(commandAcknowledge),
			channelID:                acknowledgement.command.channelID,
			reliableSequence:         acknowledgement.command.reliableSequence,
			receivedReliableSequence: acknowledgement.command.reliableSequence,
			receivedSentTime:         uint16(acknowledgement.sentTime),
		}

		size := commandSize(command.command)
		if len(payload)+protocolHeaderSize+size > int(peer.mtu) {
			peer.continueSending = true
			break
		}

		payload = appendCommand(payload, &command)
		commandCount++
		peer.acknowledgements.Remove(element)

		if protocolCommandNumber(acknowledgement.command.command&protocolCommandMask) == commandDisconnect {
			h.dispatchPeerState(peer, peerStateZombie)
		}

		element = next
	}

	return payload, commandCount, hasSentTime
}

func (h *Host) appendOutgoingCommands(peer *Peer, payload *[]byte, commandCount *int, hasSentTime *bool) {
	for *commandCount < protocolMaximumPacketCommands {
		outgoing := h.nextOutgoingCommand(peer)
		if outgoing == nil {
			break
		}

		command := &outgoing.command
		commandBytes := commandSize(command.command)
		fragmentLength := outgoing.fragmentLength

		if peer.mtu-uint32(len(*payload)+protocolHeaderSize) < uint32(commandBytes+fragmentLength) {
			peer.continueSending = true
			break
		}

		if command.command&protocolCommandFlagAcknowledge != 0 {
			var channel *channelState
			if command.channelID < uint8(len(peer.channels)) {
				channel = &peer.channels[command.channelID]
			}

			if channel != nil {
				reliableWindow := outgoing.reliableSequence / peerReliableWindowSize
				if outgoing.sendAttempts < 1 {
					channel.usedReliableWindows |= 1 << reliableWindow
					channel.reliableWindows[reliableWindow]++
				}
			}

			if outgoing.packet != nil {
				windowSize := (peer.packetThrottle * peer.windowSize) / peerPacketThrottleScale
				minimum := maxUint32(windowSize, peer.mtu)
				if peer.reliableDataInTransit+uint32(fragmentLength) > minimum {
					// This command will remain queued and be reconsidered on
					// the next send pass.
					peer.continueSending = true
					break
				}
			}

			outgoing.sendAttempts++
			if outgoing.roundTripTimeout == 0 {
				outgoing.roundTripTimeout = peer.roundTripTime + 4*peer.roundTripTimeVariance
			}
			if peer.sentReliableCommands.Len() == 0 {
				peer.nextTimeout = h.serviceTime + outgoing.roundTripTimeout
			}

			h.removeOutgoingCommand(peer, outgoing)
			peer.sentReliableCommands.PushBack(outgoing)
			outgoing.sentTime = h.serviceTime
			peer.reliableDataInTransit += uint32(fragmentLength)
			*hasSentTime = true
		} else {
			if outgoing.packet != nil && outgoing.fragmentOffset == 0 {
				peer.packetThrottleCounter += peerPacketThrottleCounter
				peer.packetThrottleCounter %= peerPacketThrottleScale
				if peer.packetThrottleCounter > peer.packetThrottle {
					h.dropUnreliableCommand(peer, outgoing)
					continue
				}
			}
			h.removeOutgoingCommand(peer, outgoing)
		}

		*payload = appendCommand(*payload, command)
		if outgoing.packet != nil {
			start := outgoing.fragmentOffset
			end := start + outgoing.fragmentLength
			*payload = append(*payload, outgoing.packet.Data[start:end]...)
		}
		(*commandCount)++
		peer.packetsSent++
	}
}

func (h *Host) maybeFinishDisconnect(peer *Peer) {
	if peer.state != peerStateDisconnectLater || peer.hasOutgoingCommands() {
		return
	}
	peer.Disconnect(peer.eventData)
}

func (h *Host) nextOutgoingCommand(peer *Peer) *outgoingCommand {
	regularElement := peer.outgoingCommands.Front()
	reliableElement := peer.outgoingSendReliableCommands.Front()

	if regularElement == nil && reliableElement == nil {
		return nil
	}
	if reliableElement == nil {
		return regularElement.Value.(*outgoingCommand)
	}
	if regularElement == nil {
		return reliableElement.Value.(*outgoingCommand)
	}

	regular := regularElement.Value.(*outgoingCommand)
	reliable := reliableElement.Value.(*outgoingCommand)
	if reliable.queueTime < regular.queueTime {
		return reliable
	}
	return regular
}

func (h *Host) removeOutgoingCommand(peer *Peer, outgoing *outgoingCommand) {
	if outgoing.command.command&protocolCommandFlagAcknowledge != 0 && outgoing.packet != nil {
		for element := peer.outgoingSendReliableCommands.Front(); element != nil; element = element.Next() {
			if element.Value.(*outgoingCommand) == outgoing {
				peer.outgoingSendReliableCommands.Remove(element)
				return
			}
		}
	}

	for element := peer.outgoingCommands.Front(); element != nil; element = element.Next() {
		if element.Value.(*outgoingCommand) == outgoing {
			peer.outgoingCommands.Remove(element)
			return
		}
	}
}

func (h *Host) dropUnreliableCommand(peer *Peer, outgoing *outgoingCommand) {
	reliableSequence := outgoing.reliableSequence
	unreliableSequence := outgoing.unreliableSequence

	current := peer.outgoingCommands.Front()
	for current != nil {
		next := current.Next()
		candidate := current.Value.(*outgoingCommand)
		if candidate == outgoing {
			peer.outgoingCommands.Remove(current)
		} else if candidate.reliableSequence == reliableSequence &&
			candidate.unreliableSequence == unreliableSequence {
			peer.outgoingCommands.Remove(current)
		} else if candidate.reliableSequence != reliableSequence ||
			candidate.unreliableSequence != unreliableSequence {
			break
		}
		current = next
	}
}

func (h *Host) queuePing(peer *Peer) {
	if peer.state != peerStateConnected {
		return
	}
	command := wireCommand{
		command:   uint8(commandPing) | protocolCommandFlagAcknowledge,
		channelID: 0xFF,
	}
	h.queueOutgoingCommand(peer, &command, nil, 0, 0)
}

func (h *Host) buildDatagram(peer *Peer, payload []byte, hasSentTime bool) ([]byte, error) {
	headerFlags := uint16(0)
	if hasSentTime {
		headerFlags |= protocolHeaderFlagSentTime
	}

	if h.compressor != nil {
		compressed := h.compressor.Compress(payload)
		if len(compressed) > 0 && len(compressed) < len(payload) {
			payload = compressed
			headerFlags |= protocolHeaderFlagCompressed
		}
	}

	headerSize := 2
	if hasSentTime {
		headerSize = 4
	}
	checksumSize := 0
	if h.checksum != nil {
		checksumSize = 4
	}

	datagram := make([]byte, headerSize+checksumSize+len(payload))
	peerID := peer.outgoingPeerID
	if peerID < protocolMaximumPeerID {
		headerFlags |= uint16(peer.outgoingSessionID) << protocolHeaderSessionShift
	}
	peerID |= headerFlags
	datagram[0] = byte(peerID >> 8)
	datagram[1] = byte(peerID)
	if hasSentTime {
		datagram[2] = byte(h.serviceTime >> 8)
		datagram[3] = byte(h.serviceTime)
	}
	copy(datagram[headerSize+checksumSize:], payload)

	if h.checksum != nil {
		connectID := uint32(0)
		if peer.outgoingPeerID < protocolMaximumPeerID {
			connectID = peer.connectID
		}
		checksum := h.checksum(connectID, datagram)
		datagram[headerSize] = byte(checksum >> 24)
		datagram[headerSize+1] = byte(checksum >> 16)
		datagram[headerSize+2] = byte(checksum >> 8)
		datagram[headerSize+3] = byte(checksum)
	}

	return datagram, nil
}

func appendCommand(dst []byte, command *wireCommand) []byte {
	size := commandSize(command.command)
	start := len(dst)
	dst = append(dst, make([]byte, size)...)
	marshalCommand(dst[start:start+size], command)
	return dst
}

func (h *Host) checkTimeouts(peer *Peer) (Event, bool) {
	element := peer.sentReliableCommands.Front()
	for element != nil {
		next := element.Next()
		outgoing := element.Value.(*outgoingCommand)
		wasFront := element == peer.sentReliableCommands.Front()

		if timeDifference(h.serviceTime, outgoing.sentTime) < outgoing.roundTripTimeout {
			element = next
			continue
		}

		if peer.earliestTimeout == 0 || timeLess(outgoing.sentTime, peer.earliestTimeout) {
			peer.earliestTimeout = outgoing.sentTime
		}

		elapsed := timeDifference(h.serviceTime, peer.earliestTimeout)
		attemptLimitReached := outgoing.sendAttempts > 0 &&
			(uint32(1)<<(outgoing.sendAttempts-1)) >= peer.timeoutLimit
		if peer.earliestTimeout != 0 &&
			(elapsed >= peer.timeoutMaximum ||
				(attemptLimitReached && elapsed >= peer.timeoutMinimum)) {
			return h.notifyDisconnect(peer, nil)
		}

		peer.packetsLost++
		outgoing.roundTripTimeout *= 2
		peer.reliableDataInTransit -= uint32(outgoing.fragmentLength)
		peer.sentReliableCommands.Remove(element)
		if outgoing.packet != nil {
			peer.outgoingSendReliableCommands.PushBack(outgoing)
		} else {
			peer.outgoingCommands.PushBack(outgoing)
		}

		if wasFront && peer.sentReliableCommands.Len() > 0 {
			front := peer.sentReliableCommands.Front().Value.(*outgoingCommand)
			peer.nextTimeout = front.sentTime + front.roundTripTimeout
		}

		element = next
	}

	return Event{}, false
}

func (h *Host) removeSentReliableCommand(peer *Peer, reliableSequence uint16, channelID uint8) protocolCommandNumber {
	var outgoing *outgoingCommand
	wasSent := true

	for element := peer.sentReliableCommands.Front(); element != nil; element = element.Next() {
		candidate := element.Value.(*outgoingCommand)
		if candidate.reliableSequence == reliableSequence && candidate.command.channelID == channelID {
			outgoing = candidate
			peer.sentReliableCommands.Remove(element)
			break
		}
	}

	if outgoing == nil {
		wasSent = false
		outgoing = h.findQueuedReliableCommand(peer.outgoingCommands.Front(), reliableSequence, channelID)
		if outgoing == nil {
			outgoing = h.findQueuedReliableCommand(peer.outgoingSendReliableCommands.Front(), reliableSequence, channelID)
		}
		if outgoing == nil {
			return commandNone
		}
		h.removeOutgoingCommand(peer, outgoing)
	}

	if channelID < uint8(len(peer.channels)) {
		channel := &peer.channels[channelID]
		window := reliableSequence / peerReliableWindowSize
		if channel.reliableWindows[window] > 0 {
			channel.reliableWindows[window]--
			if channel.reliableWindows[window] == 0 {
				channel.usedReliableWindows &^= 1 << window
			}
		}
	}

	commandNumber := protocolCommandNumber(outgoing.command.command & protocolCommandMask)

	if outgoing.packet != nil && wasSent {
		peer.reliableDataInTransit -= uint32(outgoing.fragmentLength)
	}

	if peer.sentReliableCommands.Len() > 0 {
		front := peer.sentReliableCommands.Front().Value.(*outgoingCommand)
		peer.nextTimeout = front.sentTime + front.roundTripTimeout
	}

	return commandNumber
}

func (h *Host) findQueuedReliableCommand(element *list.Element, reliableSequence uint16, channelID uint8) *outgoingCommand {
	for ; element != nil; element = element.Next() {
		outgoing := element.Value.(*outgoingCommand)
		if outgoing.command.command&protocolCommandFlagAcknowledge == 0 {
			continue
		}
		if outgoing.sendAttempts < 1 {
			break
		}
		if outgoing.reliableSequence == reliableSequence && outgoing.command.channelID == channelID {
			return outgoing
		}
	}
	return nil
}

func (h *Host) notifyDisconnect(peer *Peer, event *Event) (Event, bool) {
	if peer.state >= peerStateConnectionPending {
		h.recalculateBandwidthLimits = true
	}

	if peer.state != peerStateConnecting && peer.state < peerStateConnectionSucceeded {
		h.resetPeer(peer)
		return Event{}, false
	}

	if event != nil {
		peer.state = peerStateDisconnected
		h.resetPeer(peer)
		return Event{
			Type: EventDisconnect,
			Peer: peer,
			Data: 0,
		}, true
	}

	peer.eventData = 0
	h.dispatchPeerState(peer, peerStateZombie)
	return Event{}, false
}
