package enetgo

import (
	"encoding/binary"
	"hash/crc32"
)

const (
	rangeCoderTop    = uint32(1 << 24)
	rangeCoderBottom = uint32(1 << 16)
	maxRangeContexts = 4096
)

type frequencyContext struct {
	tree  [258]uint32
	total uint32
}

func newFrequencyContext(root bool) *frequencyContext {
	context := &frequencyContext{}
	if root {
		for symbol := 0; symbol < 256; symbol++ {
			context.add(symbol, 1)
		}
	} else {
		context.add(256, 1)
	}
	return context
}

func (c *frequencyContext) add(symbol int, delta uint32) {
	for index := symbol + 1; index < len(c.tree); index += index & -index {
		c.tree[index] += delta
	}
	c.total += delta
}

// prefix returns the sum of frequencies for symbols below symbol.
func (c *frequencyContext) prefix(symbol int) uint32 {
	sum := uint32(0)
	for index := symbol; index > 0; index -= index & -index {
		sum += c.tree[index]
	}
	return sum
}

func (c *frequencyContext) frequency(symbol int) uint32 {
	return c.prefix(symbol+1) - c.prefix(symbol)
}

func (c *frequencyContext) find(code uint32) int {
	index := 0
	for step := 256; step > 0; step >>= 1 {
		next := index + step
		if next < len(c.tree) && c.tree[next] <= code {
			code -= c.tree[next]
			index = next
		}
	}
	return index
}

func (c *frequencyContext) update(symbol int, escaped bool) {
	if escaped {
		c.add(256, 1)
	}
	c.add(symbol, 1)
	if c.total > 1<<15 {
		c.rescale()
	}
}

func (c *frequencyContext) rescale() {
	frequencies := make([]uint32, 257)
	for symbol := 0; symbol <= 256; symbol++ {
		frequencies[symbol] = c.frequency(symbol)
	}

	*c = frequencyContext{}
	for symbol, frequency := range frequencies {
		if frequency == 0 {
			continue
		}
		frequency = (frequency + 1) / 2
		if frequency == 0 {
			frequency = 1
		}
		c.add(symbol, frequency)
	}
}

type rangeEncoder struct {
	low    uint32
	range_ uint32
	out    []byte
}

func newRangeEncoder() *rangeEncoder {
	return &rangeEncoder{
		range_: ^uint32(0),
	}
}

func (e *rangeEncoder) encode(under uint32, count uint32, total uint32) {
	e.range_ /= total
	e.low += under * e.range_
	e.range_ *= count

	for {
		if (e.low ^ (e.low + e.range_)) >= rangeCoderTop {
			if e.range_ >= rangeCoderBottom {
				break
			}
			e.range_ = -e.low & (rangeCoderBottom - 1)
		}
		e.out = append(e.out, byte(e.low>>24))
		e.range_ <<= 8
		e.low <<= 8
	}
}

func (e *rangeEncoder) finish() []byte {
	for count := 0; count < 4; count++ {
		e.out = append(e.out, byte(e.low>>24))
		e.low <<= 8
	}
	return e.out
}

type rangeDecoder struct {
	low       uint32
	range_    uint32
	code      uint32
	data      []byte
	offset    int
	truncated bool
}

func newRangeDecoder(data []byte) *rangeDecoder {
	decoder := &rangeDecoder{
		range_: ^uint32(0),
		data:   data,
	}
	for count := 0; count < 4; count++ {
		decoder.code <<= 8
		decoder.code |= decoder.nextByte()
	}
	return decoder
}

func (d *rangeDecoder) nextByte() uint32 {
	if d.offset >= len(d.data) {
		d.truncated = true
		return 0
	}
	value := uint32(d.data[d.offset])
	d.offset++
	return value
}

func (d *rangeDecoder) read(total uint32) uint32 {
	d.range_ /= total
	return (d.code - d.low) / d.range_
}

func (d *rangeDecoder) decode(under uint32, count uint32, total uint32) {
	d.low += under * d.range_
	d.range_ *= count

	for {
		if (d.low ^ (d.low + d.range_)) >= rangeCoderTop {
			if d.range_ >= rangeCoderBottom {
				break
			}
			d.range_ = -d.low & (rangeCoderBottom - 1)
		}
		d.code <<= 8
		d.code |= d.nextByte()
		d.range_ <<= 8
		d.low <<= 8
	}
}

func rangeContextKey(order int, history []byte) uint32 {
	switch order {
	case 2:
		return uint32(history[len(history)-2])<<8 | uint32(history[len(history)-1])
	case 1:
		return 1<<16 | uint32(history[len(history)-1])
	default:
		return 2 << 16
	}
}

func rangeOrder(historyLength int) int {
	if historyLength >= 2 {
		return 2
	}
	return historyLength
}

func (r *RangeCoder) context(contexts map[uint32]*frequencyContext, order int, history []byte) *frequencyContext {
	key := rangeContextKey(order, history)
	context := contexts[key]
	if context == nil {
		context = newFrequencyContext(order == 0)
		contexts[key] = context
	}
	return context
}

func (r *RangeCoder) resetContexts() map[uint32]*frequencyContext {
	contexts := make(map[uint32]*frequencyContext)
	contexts[rangeContextKey(0, nil)] = newFrequencyContext(true)
	return contexts
}

func (r *RangeCoder) updateContexts(contexts map[uint32]*frequencyContext) map[uint32]*frequencyContext {
	if len(contexts) > maxRangeContexts {
		return r.resetContexts()
	}
	return contexts
}

// RangeCoder is an adaptive order-2 range compressor. It is intended for
// packet-sized payloads. Each call starts with a fresh model, so compressed
// packets are independently decodable. Its format is Go-specific and is not
// wire-compatible with ENet's range coder.
type RangeCoder struct{}

// NewRangeCoder returns a packet compressor.
func NewRangeCoder() *RangeCoder {
	return &RangeCoder{}
}

// Compress implements Compressor.
func (r *RangeCoder) Compress(src []byte) []byte {
	if len(src) == 0 {
		return nil
	}

	contexts := r.resetContexts()
	encoder := newRangeEncoder()
	history := make([]byte, 0, 2)

	for _, value := range src {
		order := rangeOrder(len(history))
		escapedContexts := make([]*frequencyContext, 0, 2)

		for {
			context := r.context(contexts, order, history)
			frequency := context.frequency(int(value))
			if frequency > 0 {
				cumulative := context.prefix(int(value))
				encoder.encode(cumulative, frequency, context.total)
				for _, escaped := range escapedContexts {
					escaped.update(int(value), true)
				}
				context.update(int(value), false)
				break
			}

			escapeFrequency := context.frequency(256)
			cumulative := context.prefix(256)
			encoder.encode(cumulative, escapeFrequency, context.total)
			escapedContexts = append(escapedContexts, context)
			order--
		}

		if len(history) < 2 {
			history = append(history, value)
		} else {
			history[0] = history[1]
			history[1] = value
		}
		contexts = r.updateContexts(contexts)
	}

	encoded := encoder.finish()
	result := make([]byte, 8+len(encoded))
	binary.BigEndian.PutUint32(result[:4], uint32(len(src)))
	binary.BigEndian.PutUint32(result[4:8], crc32.ChecksumIEEE(encoded))
	copy(result[8:], encoded)
	return result
}

// Decompress implements Compressor.
func (r *RangeCoder) Decompress(src []byte) ([]byte, error) {
	if len(src) < 8 {
		return nil, errDecompression
	}

	length := binary.BigEndian.Uint32(src[:4])
	if length > hostDefaultMaximumPacketSize {
		return nil, errDecompression
	}
	checksum := binary.BigEndian.Uint32(src[4:8])
	if crc32.ChecksumIEEE(src[8:]) != checksum {
		return nil, errDecompression
	}

	contexts := r.resetContexts()
	decoder := newRangeDecoder(src[8:])
	history := make([]byte, 0, 2)
	result := make([]byte, 0, length)

	for uint32(len(result)) < length {
		order := rangeOrder(len(history))
		escapedContexts := make([]*frequencyContext, 0, 2)
		value := 0

		for {
			context := r.context(contexts, order, history)
			total := context.total
			code := decoder.read(total)
			symbolTotal := context.prefix(256)

			if code < symbolTotal {
				value = context.find(code)
				cumulative := context.prefix(value)
				frequency := context.frequency(value)
				decoder.decode(cumulative, frequency, total)
				break
			}

			escapeFrequency := context.frequency(256)
			if escapeFrequency == 0 {
				return nil, errDecompression
			}
			decoder.decode(symbolTotal, escapeFrequency, total)
			escapedContexts = append(escapedContexts, context)
			order--
			if order < 0 {
				return nil, errDecompression
			}
		}

		for _, escaped := range escapedContexts {
			escaped.update(value, true)
		}
		context := r.context(contexts, order, history)
		context.update(value, false)

		result = append(result, byte(value))
		if len(history) < 2 {
			history = append(history, byte(value))
		} else {
			history[0] = history[1]
			history[1] = byte(value)
		}
		contexts = r.updateContexts(contexts)
	}

	if decoder.truncated {
		return nil, errDecompression
	}
	return result, nil
}
