//go:build windows

package enetgo

import (
	"net"
	"time"
)

func setSocketNonblock(conn *net.UDPConn) error {
	// Go's Windows syscall.SetNonblock is a no-op, and its Recvfrom wrapper
	// is not implemented. Use Go's deadline-aware UDP read path instead.
	return nil
}

func readPacketNonblocking(conn *net.UDPConn, buffer []byte) (int, Address, bool, error) {
	// A zero-length deadline tick avoids Go's zero-deadline behavior. This is
	// a bounded poll rather than a true nonblocking read; a native Winsock
	// WSARecvFrom implementation would remove the small wait.
	return readPacketWithDeadline(conn, buffer, time.Millisecond)
}
