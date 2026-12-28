//go:build windows

package enetgo

import (
	"errors"
	"net"
	"net/netip"
	"syscall"
)

const (
	wsaEWouldBlock = syscall.Errno(10035)
	wsaEINTR       = syscall.Errno(10004)
)

func setSocketNonblock(conn *net.UDPConn) error {
	raw, err := conn.SyscallConn()
	if err != nil {
		return err
	}

	var socketError error
	err = raw.Control(func(fd uintptr) {
		socketError = syscall.SetNonblock(syscall.Handle(fd), true)
	})
	if err != nil {
		return err
	}
	return socketError
}

func readPacketNonblocking(conn *net.UDPConn, buffer []byte) (int, Address, bool, error) {
	raw, err := conn.SyscallConn()
	if err != nil {
		return 0, Address{}, false, err
	}

	var count int
	var from syscall.Sockaddr
	var socketError error
	err = raw.Control(func(fd uintptr) {
		count, from, socketError = syscall.Recvfrom(syscall.Handle(fd), buffer, 0)
	})
	if err != nil {
		return 0, Address{}, false, err
	}
	if socketError != nil {
		if errors.Is(socketError, wsaEWouldBlock) || errors.Is(socketError, wsaEINTR) {
			return 0, Address{}, false, nil
		}
		if errors.Is(socketError, net.ErrClosed) {
			return 0, Address{}, false, ErrClosed
		}
		return 0, Address{}, false, socketError
	}

	address, ok := sockaddrToAddress(from)
	if !ok {
		return 0, Address{}, false, ErrInvalidAddress
	}
	return count, address, true, nil
}

func sockaddrToAddress(sockaddr syscall.Sockaddr) (Address, bool) {
	switch value := sockaddr.(type) {
	case *syscall.SockaddrInet4:
		address := netip.AddrFrom4(value.Addr)
		return netip.AddrPortFrom(address, uint16(value.Port)), true
	case *syscall.SockaddrInet6:
		address := netip.AddrFrom16(value.Addr).Unmap()
		return netip.AddrPortFrom(address, uint16(value.Port)), true
	default:
		return Address{}, false
	}
}
