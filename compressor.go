package enetgo

import "errors"

var errDecompression = errors.New("enet: invalid compressed payload")

// Compressor transforms command payloads before they are placed on the wire.
// Implementations may keep state between calls; a Host is not safe for
// concurrent use.
type Compressor interface {
	// Compress returns a compressed representation, or nil/empty if the
	// payload should be sent uncompressed.
	Compress(src []byte) []byte
	// Decompress expands a compressed payload.
	Decompress(src []byte) ([]byte, error)
}
