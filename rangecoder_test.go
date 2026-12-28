package enetgo

import (
	"bytes"
	"math/rand"
	"testing"
)

func TestRangeCoderRoundTrip(t *testing.T) {
	random := rand.New(rand.NewSource(1))
	randomData := make([]byte, 10000)
	_, _ = random.Read(randomData)

	tests := []struct {
		name string
		data []byte
	}{
		{name: "one byte", data: []byte{42}},
		{name: "short text", data: []byte("hello hello hello")},
		{name: "zeros", data: make([]byte, 10000)},
		{name: "sequential", data: sequentialBytes(10000)},
		{name: "random", data: randomData},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			compressor := NewRangeCoder()
			compressed := compressor.Compress(test.data)
			if len(compressed) == 0 {
				t.Fatal("Compress() returned an empty result")
			}

			decompressed, err := compressor.Decompress(compressed)
			if err != nil {
				t.Fatalf("Decompress() error = %v", err)
			}
			if !bytes.Equal(decompressed, test.data) {
				t.Fatalf("round trip differs: got %d bytes, want %d", len(decompressed), len(test.data))
			}

			again := compressor.Compress(test.data)
			if !bytes.Equal(again, compressed) {
				t.Fatal("compression is not deterministic across calls")
			}
		})
	}
}

func TestRangeCoderRejectsInvalidInput(t *testing.T) {
	compressor := NewRangeCoder()

	_, err := compressor.Decompress(nil)
	if err == nil {
		t.Fatal("Decompress(nil) succeeded, want error")
	}

	_, err = compressor.Decompress([]byte{0, 0, 0, 1, 0xFF})
	if err == nil {
		t.Fatal("Decompress() accepted a truncated stream")
	}
}

func sequentialBytes(length int) []byte {
	data := make([]byte, length)
	for index := range data {
		data[index] = byte(index)
	}
	return data
}
