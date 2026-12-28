package enetgo

// PacketFlags controls how a packet is delivered.
type PacketFlags uint32

const (
	// PacketReliable requests acknowledgement and retransmission.
	PacketReliable PacketFlags = 1 << iota
	// PacketUnsequenced sends the packet without channel sequencing.
	PacketUnsequenced
	// PacketUnreliableFragment allows a fragmented packet to use unreliable
	// delivery when the reliable flag is not set.
	PacketUnreliableFragment
)

// Packet is an application payload. Data is owned by the caller until the
// packet is sent, and by the receiver after a receive event.
type Packet struct {
	Data  []byte
	Flags PacketFlags
}

// NewPacket returns a packet containing a copy of data.
func NewPacket(data []byte, flags PacketFlags) *Packet {
	packet := &Packet{
		Data:  append([]byte(nil), data...),
		Flags: flags,
	}
	return packet
}

func (p *Packet) clone() *Packet {
	if p == nil {
		return nil
	}

	clone := &Packet{
		Data:  append([]byte(nil), p.Data...),
		Flags: p.Flags,
	}
	return clone
}
