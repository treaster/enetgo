package enetgo

import (
	"encoding/binary"
	"hash/crc32"
)

// ChecksumFunc computes an integrity checksum for a datagram. The connectID
// identifies the peer session and is zero for connection requests. Checksums
// are not cryptographic authentication.
type ChecksumFunc func(connectID uint32, datagram []byte) uint32

// CRC32Checksum returns an IEEE CRC32 checksum over connectID and datagram.
// This checksum format is Go-specific and is not ENet's optional checksum
// callback format.
func CRC32Checksum(connectID uint32, datagram []byte) uint32 {
	var id [4]byte
	binary.BigEndian.PutUint32(id[:], connectID)

	crc := crc32.NewIEEE()
	_, _ = crc.Write(id[:])
	_, _ = crc.Write(datagram)
	return crc.Sum32()
}
