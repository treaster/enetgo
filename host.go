package enetgo

import "time"

const (
	hostReceiveBufferSize          = 256 * 1024
	hostSendBufferSize             = 256 * 1024
	hostBandwidthThrottleInterval  = 1000
	hostDefaultMTU                 = 1392
	hostDefaultMaximumPacketSize   = 32 * 1024 * 1024
	hostDefaultMaximumWaitingData  = 32 * 1024 * 1024
	peerDefaultRoundTripTime       = 500
	peerDefaultPacketThrottle      = 32
	peerPacketThrottleScale        = 32
	peerPacketThrottleCounter      = 7
	peerPacketThrottleAcceleration = 2
	peerPacketThrottleDeceleration = 2
	peerPacketThrottleInterval     = 5000
	peerPacketLossScale            = 1 << 16
	peerPacketLossInterval         = 10000
	peerWindowSizeScale            = 64 * 1024
	peerTimeoutLimit               = 32
	peerTimeoutMinimum             = 5000
	peerTimeoutMaximum             = 30000
	peerPingInterval               = 500
	peerUnsequencedWindows         = 64
	peerUnsequencedWindowSize      = 1024
	peerFreeUnsequencedWindows     = 32
	peerReliableWindows            = 16
	peerReliableWindowSize         = 0x1000
	peerFreeReliableWindows        = 8
)

// EventType identifies a host event.
type EventType uint8

const (
	EventNone EventType = iota
	EventConnect
	EventDisconnect
	EventReceive
)

// Event is returned by Host.Service and Host.CheckEvents.
type Event struct {
	Type    EventType
	Peer    *Peer
	Channel uint8
	Data    uint32
	Packet  *Packet
}

// HostConfig controls a Host. Zero values select ENet-compatible defaults.
type HostConfig struct {
	// Address is the local address to bind. A nil address binds an ephemeral
	// port on all interfaces.
	Address *Address
	// PeerCount is the maximum number of peer slots to allocate.
	PeerCount int
	// ChannelLimit is the maximum number of channels accepted from a peer.
	ChannelLimit int
	// IncomingBandwidth and OutgoingBandwidth are bytes per second. Zero means
	// unlimited.
	IncomingBandwidth uint32
	OutgoingBandwidth uint32
	// MTU is the largest UDP payload the host will send.
	MTU uint32
	// MaxPacketSize is the largest application packet accepted.
	MaxPacketSize int
	// MaxWaitingData bounds reassembly and dispatch memory per peer.
	MaxWaitingData int
	// DuplicatePeers limits peers from the same IP address. Zero selects the
	// protocol maximum.
	DuplicatePeers int
	// Checksum, when non-nil, adds a four-byte integrity check to each packet.
	// It is not a cryptographic authentication mechanism.
	Checksum ChecksumFunc
	// Compressor, when non-nil, enables payload compression.
	Compressor Compressor
	// Intercept, when non-nil, observes raw datagrams before protocol handling.
	Intercept InterceptFunc
	// RandomSeed makes connection ID generation deterministic when non-zero.
	RandomSeed uint32
}

// Host owns a UDP transport and a fixed set of peers.
type Host struct {
	config                     HostConfig
	transport                  packetTransport
	clock                      clock
	epoch                      time.Time
	serviceTime                uint32
	address                    Address
	receivedAddress            Address
	peers                      []*Peer
	channelLimit               int
	mtu                        uint32
	randomSeed                 uint32
	dispatchQueue              []*Peer
	totalQueued                uint32
	connectedPeers             int
	bandwidthLimitedPeers      int
	duplicatePeers             int
	maximumPacketSize          int
	maximumWaitingData         int
	incomingBandwidth          uint32
	outgoingBandwidth          uint32
	bandwidthThrottleEpoch     uint32
	recalculateBandwidthLimits bool
	checksum                   ChecksumFunc
	compressor                 Compressor
	intercept                  InterceptFunc
	totalSentData              uint64
	totalSentPackets           uint64
	totalReceivedData          uint64
	totalReceivedPackets       uint64
	readBuffer                 []byte
	closed                     bool
}

// NewHost creates a host and binds its UDP socket.
func NewHost(config HostConfig) (*Host, error) {
	transport, err := newUDPTransport(config.Address)
	if err != nil {
		return nil, err
	}

	host, err := newHostWithTransport(config, transport, realClock{})
	if err != nil {
		_ = transport.Close()
		return nil, err
	}
	return host, nil
}

func newHostWithTransport(config HostConfig, transport packetTransport, hostClock clock) (*Host, error) {
	if config.PeerCount < 0 || config.PeerCount > protocolMaximumPeerID {
		return nil, ErrTooManyPeers
	}
	if config.Address != nil && !config.Address.IsValid() {
		return nil, ErrInvalidAddress
	}

	channelLimit := config.ChannelLimit
	if channelLimit <= 0 || channelLimit > protocolMaximumChannelCount {
		channelLimit = protocolMaximumChannelCount
	}

	mtu := config.MTU
	if mtu == 0 {
		mtu = hostDefaultMTU
	}
	if mtu < protocolMinimumMTU {
		mtu = protocolMinimumMTU
	}
	if mtu > protocolMaximumMTU {
		mtu = protocolMaximumMTU
	}

	maxPacketSize := config.MaxPacketSize
	if maxPacketSize <= 0 {
		maxPacketSize = hostDefaultMaximumPacketSize
	}

	maxWaitingData := config.MaxWaitingData
	if maxWaitingData <= 0 {
		maxWaitingData = hostDefaultMaximumWaitingData
	}

	duplicatePeers := config.DuplicatePeers
	if duplicatePeers <= 0 {
		duplicatePeers = protocolMaximumPeerID
	}

	randomSeed := config.RandomSeed
	if randomSeed == 0 {
		randomSeed = uint32(time.Now().UnixNano())
	}

	host := &Host{
		config:             config,
		transport:          transport,
		clock:              hostClock,
		epoch:              hostClock.Now().Add(-time.Hour),
		address:            transport.LocalAddress(),
		peers:              make([]*Peer, config.PeerCount),
		channelLimit:       channelLimit,
		mtu:                mtu,
		randomSeed:         randomSeed,
		duplicatePeers:     duplicatePeers,
		maximumPacketSize:  maxPacketSize,
		maximumWaitingData: maxWaitingData,
		incomingBandwidth:  config.IncomingBandwidth,
		outgoingBandwidth:  config.OutgoingBandwidth,
		checksum:           config.Checksum,
		compressor:         config.Compressor,
		intercept:          config.Intercept,
		readBuffer:         make([]byte, maxDatagramSize),
	}

	for index := range host.peers {
		peer := &Peer{
			host:           host,
			incomingPeerID: uint16(index),
		}
		host.peers[index] = peer
		host.resetPeer(peer)
	}

	return host, nil
}

// Address returns the bound local address.
func (h *Host) Address() Address {
	return h.address
}

// Close releases the underlying UDP socket. It does not emit disconnect
// events for connected peers.
func (h *Host) Close() error {
	if h.closed {
		return nil
	}
	h.closed = true
	return h.transport.Close()
}

// Connect allocates a peer slot and starts the ENet-style handshake.
func (h *Host) Connect(address Address, channelCount int, data uint32) (*Peer, error) {
	if h.closed {
		return nil, ErrClosed
	}
	if !address.IsValid() {
		return nil, ErrInvalidAddress
	}

	if channelCount < protocolMinimumChannelCount {
		channelCount = protocolMinimumChannelCount
	}
	if channelCount > protocolMaximumChannelCount {
		channelCount = protocolMaximumChannelCount
	}

	var peer *Peer
	for _, candidate := range h.peers {
		if candidate.state == peerStateDisconnected {
			peer = candidate
			break
		}
	}
	if peer == nil {
		return nil, ErrNoAvailablePeer
	}

	h.initializeChannels(peer, channelCount)
	peer.state = peerStateConnecting
	peer.address = address
	peer.connectID = h.random()
	peer.mtu = h.mtu

	if h.outgoingBandwidth == 0 {
		peer.windowSize = protocolMaximumWindowSize
	} else {
		peer.windowSize = (h.outgoingBandwidth / peerWindowSizeScale) * protocolMinimumWindowSize
	}
	peer.windowSize = clampWindow(peer.windowSize)

	command := wireCommand{
		command:              uint8(commandConnect) | protocolCommandFlagAcknowledge,
		channelID:            0xFF,
		outgoingPeerID:       peer.incomingPeerID,
		incomingSessionID:    peer.incomingSessionID,
		outgoingSessionID:    peer.outgoingSessionID,
		mtu:                  peer.mtu,
		windowSize:           peer.windowSize,
		channelCount:         uint32(channelCount),
		incomingBandwidth:    h.incomingBandwidth,
		outgoingBandwidth:    h.outgoingBandwidth,
		throttleInterval:     peer.packetThrottleInterval,
		throttleAcceleration: peer.packetThrottleAcceleration,
		throttleDeceleration: peer.packetThrottleDeceleration,
		connectID:            peer.connectID,
		data:                 data,
	}
	h.queueOutgoingCommand(peer, &command, nil, 0, 0)

	return peer, nil
}

// Broadcast sends a copy of packet to every connected peer.
func (h *Host) Broadcast(channelID uint8, packet *Packet) error {
	if h.closed {
		return ErrClosed
	}

	for _, peer := range h.peers {
		if peer.state != peerStateConnected {
			continue
		}
		_ = h.sendPacket(peer, channelID, packet)
	}
	return nil
}

// CheckEvents dispatches an already queued event without waiting.
func (h *Host) CheckEvents() (Event, bool, error) {
	if h.closed {
		return Event{}, false, ErrClosed
	}

	event, ok := h.dispatchIncomingCommands()
	return event, ok, nil
}

// Flush sends queued outgoing commands without waiting for incoming packets.
func (h *Host) Flush() error {
	if h.closed {
		return ErrClosed
	}

	h.serviceTime = h.now()
	_, _, err := h.sendOutgoingCommands(nil, false)
	return err
}

// Service processes network traffic and returns at most one event. A zero
// timeout performs a nonblocking poll.
func (h *Host) Service(timeout time.Duration) (Event, bool, error) {
	if h.closed {
		return Event{}, false, ErrClosed
	}

	event, ok := h.dispatchIncomingCommands()
	if ok {
		return event, true, nil
	}

	h.serviceTime = h.now()
	deadline := time.Now().Add(timeout)

	for {
		h.maybeThrottleBandwidth()

		event, ok, err := h.sendOutgoingCommands(nil, true)
		if err != nil {
			return Event{}, false, err
		}
		if ok {
			return event, true, nil
		}

		hadPacket, err := h.receiveIncomingCommands(nil)
		if err != nil {
			return Event{}, false, err
		}

		event, ok, err = h.sendOutgoingCommands(nil, true)
		if err != nil {
			return Event{}, false, err
		}
		if ok {
			return event, true, nil
		}

		event, ok = h.dispatchIncomingCommands()
		if ok {
			return event, true, nil
		}

		if hadPacket {
			continue
		}

		remaining := time.Until(deadline)
		if remaining <= 0 {
			return Event{}, false, nil
		}

		hadPacket, err = h.receiveIncomingCommands(nil, remaining)
		if err != nil {
			return Event{}, false, err
		}
		if !hadPacket {
			return Event{}, false, nil
		}

		event, ok = h.dispatchIncomingCommands()
		if ok {
			return event, true, nil
		}
	}
}

func (h *Host) now() uint32 {
	elapsed := h.clock.Now().Sub(h.epoch)
	return uint32(elapsed / time.Millisecond)
}

func (h *Host) random() uint32 {
	h.randomSeed += 0x6D2B79F5
	n := h.randomSeed
	n = (n ^ (n >> 15)) * (n | 1)
	n ^= n + (n^(n>>7))*(n|61)
	return n ^ (n >> 14)
}

func clampWindow(window uint32) uint32 {
	if window < protocolMinimumWindowSize {
		return protocolMinimumWindowSize
	}
	if window > protocolMaximumWindowSize {
		return protocolMaximumWindowSize
	}
	return window
}

func (h *Host) maybeThrottleBandwidth() {
	if timeDifference(h.serviceTime, h.bandwidthThrottleEpoch) < hostBandwidthThrottleInterval {
		return
	}
	h.bandwidthThrottleEpoch = h.serviceTime
	if h.connectedPeers == 0 {
		return
	}

	// The detailed bandwidth allocator is implemented in bandwidth.go.
	h.throttleBandwidth()
}
