package enet

import "time"

type clock interface {
	Now() time.Time
}

type realClock struct{}

func (realClock) Now() time.Time {
	return time.Now()
}

func timeLess(a uint32, b uint32) bool {
	return int32(a-b) < 0
}

func timeLessEqual(a uint32, b uint32) bool {
	return int32(a-b) <= 0
}

func timeGreater(a uint32, b uint32) bool {
	return int32(a-b) > 0
}

func timeGreaterEqual(a uint32, b uint32) bool {
	return int32(a-b) >= 0
}

func timeDifference(a uint32, b uint32) uint32 {
	return a - b
}
