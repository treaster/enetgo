//go:build !darwin && !linux && !windows

package enetgo

import (
	"net"
	"time"
)

func setSocketNonblock(conn *net.UDPConn) error {
	return nil
}

func readPacketNonblocking(conn *net.UDPConn, buffer []byte) (int, Address, bool, error) {
	// A small positive deadline avoids Go's zero-deadline behavior while
	// keeping this fallback close to a nonblocking poll.
	return readPacketWithDeadline(conn, buffer, time.Millisecond)
}
