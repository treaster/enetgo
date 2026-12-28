package enetgo

import "testing"

func BenchmarkRangeCoderCompress1K(b *testing.B) {
	data := sequentialBytes(1024)
	compressor := NewRangeCoder()

	b.SetBytes(int64(len(data)))
	b.ResetTimer()
	for iteration := 0; iteration < b.N; iteration++ {
		_ = compressor.Compress(data)
	}
}

func BenchmarkRangeCoderDecompress1K(b *testing.B) {
	data := sequentialBytes(1024)
	compressor := NewRangeCoder()
	compressed := compressor.Compress(data)

	b.SetBytes(int64(len(data)))
	b.ResetTimer()
	for iteration := 0; iteration < b.N; iteration++ {
		_, _ = compressor.Decompress(compressed)
	}
}
