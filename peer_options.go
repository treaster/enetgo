package enetgo

// ChannelCount returns the number of channels negotiated for this peer.
func (p *Peer) ChannelCount() int {
	return len(p.channels)
}

// MTU returns the current path MTU used for this peer.
func (p *Peer) MTU() uint32 {
	return p.mtu
}

// RemotePeerID returns the peer ID used by the remote host for this
// connection.
func (p *Peer) RemotePeerID() uint16 {
	return p.outgoingPeerID
}
