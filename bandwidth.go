package enetgo

func (h *Host) throttleBandwidth() {
	now := h.serviceTime
	elapsed := timeDifference(now, h.bandwidthThrottleEpoch)
	if elapsed < hostBandwidthThrottleInterval {
		return
	}

	h.bandwidthThrottleEpoch = now
	peersRemaining := uint32(h.connectedPeers)
	if peersRemaining == 0 {
		return
	}

	dataTotal := ^uint32(0)
	bandwidth := ^uint32(0)
	throttle := uint32(0)
	needsAdjustment := h.bandwidthLimitedPeers > 0

	if h.outgoingBandwidth != 0 {
		dataTotal = 0
		bandwidth = (h.outgoingBandwidth * elapsed) / 1000
		for _, peer := range h.peers {
			if peer.state != peerStateConnected && peer.state != peerStateDisconnectLater {
				continue
			}
			dataTotal += peer.outgoingDataTotal
		}
	}

	for peersRemaining > 0 && needsAdjustment {
		needsAdjustment = false

		if dataTotal <= bandwidth {
			throttle = peerPacketThrottleScale
		} else if dataTotal > 0 {
			throttle = (bandwidth * peerPacketThrottleScale) / dataTotal
		}

		for _, peer := range h.peers {
			if (peer.state != peerStateConnected && peer.state != peerStateDisconnectLater) ||
				peer.incomingBandwidth == 0 ||
				peer.outgoingBandwidthThrottleEpoch == now {
				continue
			}

			peerBandwidth := (peer.incomingBandwidth * elapsed) / 1000
			if (throttle*peer.outgoingDataTotal)/peerPacketThrottleScale <= peerBandwidth {
				continue
			}

			if peer.outgoingDataTotal == 0 {
				peer.packetThrottleLimit = peerPacketThrottleScale
			} else {
				peer.packetThrottleLimit = (peerBandwidth * peerPacketThrottleScale) / peer.outgoingDataTotal
			}
			if peer.packetThrottleLimit == 0 {
				peer.packetThrottleLimit = 1
			}
			if peer.packetThrottle > peer.packetThrottleLimit {
				peer.packetThrottle = peer.packetThrottleLimit
			}

			peer.outgoingBandwidthThrottleEpoch = now
			peer.incomingDataTotal = 0
			peer.outgoingDataTotal = 0

			needsAdjustment = true
			peersRemaining--
			if peersRemaining == 0 {
				break
			}
			bandwidth = subtractSaturated(bandwidth, peerBandwidth)
			dataTotal = subtractSaturated(dataTotal, peerBandwidth)
		}
	}

	if peersRemaining > 0 {
		if dataTotal <= bandwidth {
			throttle = peerPacketThrottleScale
		} else if dataTotal > 0 {
			throttle = (bandwidth * peerPacketThrottleScale) / dataTotal
		}

		for _, peer := range h.peers {
			if (peer.state != peerStateConnected && peer.state != peerStateDisconnectLater) ||
				peer.outgoingBandwidthThrottleEpoch == now {
				continue
			}

			peer.packetThrottleLimit = throttle
			if peer.packetThrottle > peer.packetThrottleLimit {
				peer.packetThrottle = peer.packetThrottleLimit
			}
			peer.incomingDataTotal = 0
			peer.outgoingDataTotal = 0
		}
	}

	if h.recalculateBandwidthLimits {
		h.recalculateBandwidthLimits = false
		h.recalculateBandwidth()
	}
}

func (h *Host) recalculateBandwidth() {
	peersRemaining := uint32(h.connectedPeers)
	bandwidth := h.incomingBandwidth
	bandwidthLimit := uint32(0)
	needsAdjustment := true

	if bandwidth == 0 {
		bandwidthLimit = 0
	} else {
		for peersRemaining > 0 && needsAdjustment {
			needsAdjustment = false
			bandwidthLimit = bandwidth / peersRemaining

			for _, peer := range h.peers {
				if (peer.state != peerStateConnected && peer.state != peerStateDisconnectLater) ||
					peer.incomingBandwidthThrottleEpoch == h.serviceTime {
					continue
				}
				if peer.outgoingBandwidth > 0 && peer.outgoingBandwidth >= bandwidthLimit {
					continue
				}

				peer.incomingBandwidthThrottleEpoch = h.serviceTime
				needsAdjustment = true
				peersRemaining--
				if peersRemaining == 0 {
					break
				}
				bandwidth = subtractSaturated(bandwidth, peer.outgoingBandwidth)
			}
		}
	}

	for _, peer := range h.peers {
		if peer.state != peerStateConnected && peer.state != peerStateDisconnectLater {
			continue
		}

		command := wireCommand{
			command:           uint8(commandBandwidthLimit) | protocolCommandFlagAcknowledge,
			channelID:         0xFF,
			outgoingBandwidth: h.outgoingBandwidth,
		}
		if peer.incomingBandwidthThrottleEpoch == h.serviceTime {
			command.incomingBandwidth = peer.outgoingBandwidth
		} else {
			command.incomingBandwidth = bandwidthLimit
		}
		h.queueOutgoingCommand(peer, &command, nil, 0, 0)
	}
}

func subtractSaturated(value uint32, amount uint32) uint32 {
	if amount > value {
		return 0
	}
	return value - amount
}
