//go:build windows

package enetgo

import (
	"errors"
	"net"
	"runtime"
	"syscall"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

const (
	pollReadNormal = 0x0100
	pollReadBand   = 0x0200
)

type wsaPollFD struct {
	fd      uintptr
	events  int16
	revents int16
}

var (
	wsaPoll          = windows.NewLazySystemDLL("ws2_32.dll").NewProc("WSAPoll")
	errWSAPollFailed = errors.New("enet: WSAPoll failed")
)

func setSocketNonblock(conn *net.UDPConn) error {
	// Go's Windows runtime already puts sockets into nonblocking mode. The
	// zero-timeout read path uses WSAPoll for readiness and then Go's UDP
	// receive path, avoiding the unimplemented syscall.Recvfrom wrapper.
	return nil
}

func readPacketNonblocking(conn *net.UDPConn, buffer []byte) (int, Address, bool, error) {
	readable, err := pollReadable(conn)
	if err != nil {
		if errors.Is(err, net.ErrClosed) {
			return 0, Address{}, false, ErrClosed
		}
		return 0, Address{}, false, err
	}
	if !readable {
		return 0, Address{}, false, nil
	}

	// WSAPoll established readability. The short deadline is only a guard
	// against an unexpected race with another reader; normally this returns
	// immediately with the queued datagram.
	return readPacketWithDeadline(conn, buffer, time.Millisecond)
}

func pollReadable(conn *net.UDPConn) (bool, error) {
	raw, err := conn.SyscallConn()
	if err != nil {
		return false, err
	}

	var readable bool
	var pollError error
	err = raw.Control(func(fd uintptr) {
		pollFD := wsaPollFD{
			fd:     fd,
			events: pollReadNormal | pollReadBand,
		}
		result, _, callError := wsaPoll.Call(
			uintptr(unsafe.Pointer(&pollFD)),
			1,
			0,
		)
		runtime.KeepAlive(&pollFD)

		if int32(result) == -1 {
			if callError == nil || errors.Is(callError, syscall.Errno(0)) {
				pollError = errWSAPollFailed
			} else {
				pollError = callError
			}
			return
		}
		readable = result > 0 && pollFD.revents != 0
	})
	if err != nil {
		return false, err
	}
	if pollError != nil {
		return false, pollError
	}
	return readable, nil
}
