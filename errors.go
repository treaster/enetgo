package enetgo

import "errors"

var (
	ErrClosed              = errors.New("enet: host is closed")
	ErrInvalidAddress      = errors.New("enet: invalid address")
	ErrInvalidChannel      = errors.New("enet: invalid channel")
	ErrInvalidPacket       = errors.New("enet: invalid packet")
	ErrNoAvailablePeer     = errors.New("enet: no peer slot is available")
	ErrPacketTooLarge      = errors.New("enet: packet is too large")
	ErrPeerNotConnected    = errors.New("enet: peer is not connected")
	ErrTooManyPeers        = errors.New("enet: too many peers")
	ErrUnsupportedProtocol = errors.New("enet: unsupported protocol packet")
)
