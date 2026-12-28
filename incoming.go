package enetgo

type fragmentKey struct {
	channelID        uint8
	reliableSequence uint16
	startSequence    uint16
	totalLength      uint32
	fragmentCount    uint32
	reliable         bool
}

func (h *Host) initializeChannels(peer *Peer, count int) {
	peer.channels = make([]channelState, count)
	for index := range peer.channels {
		peer.channels[index].incomingReliable = make(map[uint16]*incomingCommand)
		peer.channels[index].incomingReliableFragments = make(map[fragmentKey]*incomingCommand)
		peer.channels[index].incomingUnreliableFragments = make(map[fragmentKey]*incomingCommand)
	}
}

func (h *Host) queueIncomingCommand(peer *Peer, command *wireCommand, payload []byte, flags PacketFlags) (*incomingCommand, bool) {
	channelID := command.channelID
	if int(channelID) >= len(peer.channels) {
		return nil, false
	}

	channel := &peer.channels[channelID]
	number := protocolCommandNumber(command.command & protocolCommandMask)

	if number == commandSendUnsequenced {
		return h.queueUnsequencedCommand(peer, channel, command, payload)
	}

	if number == commandSendUnreliable || number == commandSendUnreliableFragment {
		return h.queueUnreliableCommand(peer, channel, command, payload)
	}

	if number != commandSendReliable && number != commandSendFragment {
		return nil, true
	}

	if peer.state == peerStateDisconnectLater {
		return nil, true
	}

	if command.reliableSequence == channel.incomingReliableSequence {
		return nil, true
	}

	if !h.withinReliableWindow(channel, command.reliableSequence) {
		return nil, true
	}

	if channel.incomingReliable[command.reliableSequence] != nil {
		return nil, true
	}

	packet := &Packet{
		Data:  append([]byte(nil), payload...),
		Flags: flags,
	}
	if peer.totalWaitingData >= h.maximumWaitingData {
		return nil, false
	}

	incoming := &incomingCommand{
		command: *command,
		packet:  packet,
	}
	peer.totalWaitingData += len(packet.Data)
	channel.incomingReliable[command.reliableSequence] = incoming
	h.dispatchReliableCommands(peer, channel)

	return incoming, true
}

func (h *Host) queueUnreliableCommand(peer *Peer, channel *channelState, command *wireCommand, payload []byte) (*incomingCommand, bool) {
	if peer.state == peerStateDisconnectLater {
		return nil, true
	}

	if !h.withinReliableWindow(channel, command.reliableSequence) {
		return nil, true
	}

	if !h.acceptUnreliableSequence(channel, command.reliableSequence, command.unreliableSequence) {
		return nil, true
	}

	packet := &Packet{
		Data:  append([]byte(nil), payload...),
		Flags: 0,
	}
	if peer.totalWaitingData >= h.maximumWaitingData {
		return nil, false
	}

	incoming := &incomingCommand{
		command:            *command,
		unreliableSequence: command.unreliableSequence,
		packet:             packet,
	}
	peer.totalWaitingData += len(packet.Data)

	h.dispatchIncomingPacket(peer, incoming, command.channelID)
	return incoming, true
}

func (h *Host) queueUnsequencedCommand(peer *Peer, channel *channelState, command *wireCommand, payload []byte) (*incomingCommand, bool) {
	if peer.state == peerStateDisconnectLater {
		return nil, true
	}

	group := uint32(command.unreliableSequence)
	index := group % peerUnsequencedWindowSize

	if group < uint32(peer.incomingUnsequencedGroup) {
		group += 0x10000
	}
	if group >= uint32(peer.incomingUnsequencedGroup)+peerFreeUnsequencedWindows*peerUnsequencedWindowSize {
		return nil, true
	}

	group &= 0xFFFF
	if group-index != uint32(peer.incomingUnsequencedGroup) {
		peer.incomingUnsequencedGroup = uint16(group - index)
		for bit := range peer.unsequencedWindow {
			peer.unsequencedWindow[bit] = 0
		}
	} else if peer.unsequencedWindow[index/32]&(1<<(index%32)) != 0 {
		return nil, true
	}

	packet := &Packet{
		Data:  append([]byte(nil), payload...),
		Flags: PacketUnsequenced,
	}
	if peer.totalWaitingData >= h.maximumWaitingData {
		return nil, false
	}

	incoming := &incomingCommand{
		command:            *command,
		unreliableSequence: command.unreliableSequence,
		packet:             packet,
	}
	peer.totalWaitingData += len(packet.Data)
	peer.unsequencedWindow[index/32] |= 1 << (index % 32)

	h.dispatchIncomingPacket(peer, incoming, command.channelID)
	return incoming, true
}

func (h *Host) queueIncomingFragment(peer *Peer, command *wireCommand, payload []byte, reliable bool) (*incomingCommand, bool) {
	channel := &peer.channels[command.channelID]
	key := fragmentKey{
		channelID:        command.channelID,
		reliableSequence: command.reliableSequence,
		startSequence:    command.startSequenceNumber,
		totalLength:      command.totalLength,
		fragmentCount:    command.fragmentCount,
		reliable:         reliable,
	}

	if reliable {
		if command.startSequenceNumber == channel.incomingReliableSequence ||
			sequenceGreater(channel.incomingReliableSequence, command.startSequenceNumber) {
			return nil, true
		}
	}

	var incoming *incomingCommand
	if reliable {
		incoming = channel.incomingReliableFragments[key]
	} else {
		incoming = channel.incomingUnreliableFragments[key]
	}

	if incoming != nil {
		if incoming.fragmentCount != command.fragmentCount ||
			uint32(len(incoming.packet.Data)) != command.totalLength {
			return nil, false
		}
	} else {
		if peer.totalWaitingData >= h.maximumWaitingData {
			return nil, false
		}

		flags := PacketFlags(0)
		if reliable {
			flags = PacketReliable
		} else {
			flags = PacketUnreliableFragment
		}

		incoming = &incomingCommand{
			command:            *command,
			unreliableSequence: command.startSequenceNumber,
			packet: &Packet{
				Data:  make([]byte, command.totalLength),
				Flags: flags,
			},
			fragmentCount:      command.fragmentCount,
			fragmentsRemaining: command.fragmentCount,
			fragments:          make([]bool, command.fragmentCount),
		}
		peer.totalWaitingData += len(incoming.packet.Data)

		if reliable {
			channel.incomingReliableFragments[key] = incoming
		} else {
			channel.incomingUnreliableFragments[key] = incoming
		}
	}

	index := command.fragmentNumber
	if index >= command.fragmentCount || incoming.fragments[index] {
		return incoming, true
	}

	copy(incoming.packet.Data[command.fragmentOffset:], payload)
	incoming.fragments[index] = true
	incoming.fragmentsRemaining--

	if incoming.fragmentsRemaining > 0 {
		return incoming, true
	}

	if reliable {
		delete(channel.incomingReliableFragments, key)
		incoming.command.reliableSequence = command.startSequenceNumber
		channel.incomingReliable[command.startSequenceNumber] = incoming
		h.dispatchReliableCommands(peer, channel)
	} else {
		delete(channel.incomingUnreliableFragments, key)
		h.dispatchUnreliableFragment(peer, channel, incoming)
	}

	return incoming, true
}

func (h *Host) dispatchReliableCommands(peer *Peer, channel *channelState) {
	for {
		nextSequence := channel.incomingReliableSequence + 1
		incoming := channel.incomingReliable[nextSequence]
		if incoming == nil || incoming.fragmentsRemaining > 0 {
			return
		}

		delete(channel.incomingReliable, nextSequence)
		channel.incomingReliableSequence = incoming.command.reliableSequence
		if incoming.fragmentCount > 0 {
			channel.incomingReliableSequence += uint16(incoming.fragmentCount - 1)
		}
		channel.incomingUnreliableSequence = 0
		h.dispatchIncomingPacket(peer, incoming, incoming.command.channelID)
	}
}

func (h *Host) dispatchUnreliableFragment(peer *Peer, channel *channelState, incoming *incomingCommand) {
	command := &incoming.command
	if !h.acceptUnreliableSequence(channel, command.reliableSequence, incoming.unreliableSequence) {
		h.discardIncomingCommand(peer, incoming)
		return
	}

	h.dispatchIncomingPacket(peer, incoming, command.channelID)
}

func (h *Host) dispatchIncomingPacket(peer *Peer, incoming *incomingCommand, channelID uint8) {
	incoming.command.channelID = channelID
	peer.dispatchedCommands.PushBack(incoming)
	h.enqueueDispatch(peer)
}

func (h *Host) discardIncomingCommand(peer *Peer, incoming *incomingCommand) {
	peer.totalWaitingData -= len(incoming.packet.Data)
	if peer.totalWaitingData < 0 {
		peer.totalWaitingData = 0
	}
}

func (h *Host) receiveFromPeer(peer *Peer) *incomingCommand {
	element := peer.dispatchedCommands.Front()
	if element == nil {
		return nil
	}

	incoming := peer.dispatchedCommands.Remove(element).(*incomingCommand)
	peer.totalWaitingData -= len(incoming.packet.Data)
	if peer.totalWaitingData < 0 {
		peer.totalWaitingData = 0
	}
	return incoming
}

func (h *Host) acceptUnreliableSequence(channel *channelState, reliableSequence uint16, unreliableSequence uint16) bool {
	if sequenceGreater(channel.incomingReliableSequence, reliableSequence) {
		return false
	}

	if reliableSequence == channel.incomingReliableSequence {
		if unreliableSequence <= channel.incomingUnreliableSequence {
			return false
		}
		channel.incomingUnreliableSequence = unreliableSequence
		return true
	}

	if reliableSequence == channel.incomingUnreliableReliableSequence {
		if unreliableSequence <= channel.incomingUnreliableSequence {
			return false
		}
	} else if !sequenceGreater(reliableSequence, channel.incomingUnreliableReliableSequence) {
		return false
	}

	channel.incomingUnreliableReliableSequence = reliableSequence
	channel.incomingUnreliableSequence = unreliableSequence
	return true
}

func (h *Host) withinReliableWindow(channel *channelState, sequence uint16) bool {
	reliableWindow := sequence / peerReliableWindowSize
	currentWindow := channel.incomingReliableSequence / peerReliableWindowSize

	if sequence < channel.incomingReliableSequence {
		reliableWindow += peerReliableWindows
	}

	return reliableWindow >= currentWindow &&
		reliableWindow < currentWindow+peerFreeReliableWindows-1
}

func sequenceGreater(a uint16, b uint16) bool {
	return int16(a-b) > 0
}

func (h *Host) dispatchIncomingCommands() (Event, bool) {
	for len(h.dispatchQueue) > 0 {
		peer := h.dispatchQueue[0]
		h.dispatchQueue = h.dispatchQueue[1:]
		peer.needsDispatch = false

		switch peer.state {
		case peerStateConnectionPending, peerStateConnectionSucceeded:
			h.changePeerState(peer, peerStateConnected)
			event := Event{
				Type: EventConnect,
				Peer: peer,
				Data: peer.eventData,
			}
			return event, true

		case peerStateZombie:
			h.recalculateBandwidthLimits = true
			event := Event{
				Type: EventDisconnect,
				Peer: peer,
				Data: peer.eventData,
			}
			h.resetPeer(peer)
			return event, true

		case peerStateConnected:
			incoming := h.receiveFromPeer(peer)
			if incoming == nil {
				continue
			}
			event := Event{
				Type:    EventReceive,
				Peer:    peer,
				Channel: incoming.command.channelID,
				Packet:  incoming.packet,
			}
			if peer.dispatchedCommands.Len() > 0 {
				h.enqueueDispatch(peer)
			}
			return event, true
		}
	}

	return Event{}, false
}
