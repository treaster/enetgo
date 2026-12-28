package enetgo

import (
	"bytes"
	"testing"
)

func FuzzRangeCoderRoundTrip(f *testing.F) {
	f.Add([]byte("hello hello hello"))
	f.Add(bytes.Repeat([]byte{0}, 1024))
	f.Add(sequentialBytes(4096))

	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) == 0 || len(data) > 64*1024 {
			t.Skip()
		}

		compressor := NewRangeCoder()
		compressed := compressor.Compress(data)
		decompressed, err := compressor.Decompress(compressed)
		if err != nil {
			t.Fatalf("Decompress() error = %v", err)
		}
		if !bytes.Equal(decompressed, data) {
			t.Fatalf("round trip differs for %d bytes", len(data))
		}
	})
}
