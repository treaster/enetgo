package enetgo

// SetChannelLimit changes the maximum channel count accepted for future
// incoming connections.
func (h *Host) SetChannelLimit(channelLimit int) {
	if channelLimit <= 0 || channelLimit > protocolMaximumChannelCount {
		channelLimit = protocolMaximumChannelCount
	}
	if channelLimit < protocolMinimumChannelCount {
		channelLimit = protocolMinimumChannelCount
	}
	h.channelLimit = channelLimit
}

// SetBandwidthLimit changes the incoming and outgoing bandwidth limits in
// bytes per second. Zero means unlimited.
func (h *Host) SetBandwidthLimit(incoming uint32, outgoing uint32) {
	h.incomingBandwidth = incoming
	h.outgoingBandwidth = outgoing
	h.recalculateBandwidthLimits = true
}

// SetCompressor changes the payload compressor for future packets. Both ends
// of a connection must use compatible compressor settings.
func (h *Host) SetCompressor(compressor Compressor) {
	h.compressor = compressor
}

// SetChecksum changes the integrity checksum for future packets. Both ends of
// a connection must use the same checksum function.
func (h *Host) SetChecksum(checksum ChecksumFunc) {
	h.checksum = checksum
}

// SetIntercept changes the raw-datagram interceptor.
func (h *Host) SetIntercept(intercept InterceptFunc) {
	h.intercept = intercept
}

// ConnectedPeers returns the number of currently connected peers.
func (h *Host) ConnectedPeers() int {
	return h.connectedPeers
}

// HostStats is a snapshot of host traffic counters.
type HostStats struct {
	SentData        uint64
	SentPackets     uint64
	ReceivedData    uint64
	ReceivedPackets uint64
	ConnectedPeers  int
}

// Stats returns a snapshot of host traffic counters. The counters are not
// reset automatically.
func (h *Host) Stats() HostStats {
	return HostStats{
		SentData:        h.totalSentData,
		SentPackets:     h.totalSentPackets,
		ReceivedData:    h.totalReceivedData,
		ReceivedPackets: h.totalReceivedPackets,
		ConnectedPeers:  h.connectedPeers,
	}
}
