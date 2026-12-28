package enetgo

import (
	"errors"
	"io"
	"net"
	"net/netip"
	"os"
	"time"
)

type packetTransport interface {
	ReadPacket(buffer []byte, timeout time.Duration) (int, Address, bool, error)
	WritePacket(buffer []byte, address Address) error
	LocalAddress() Address
	Close() error
}

type udpTransport struct {
	conn *net.UDPConn
}

func newUDPTransport(address *Address) (*udpTransport, error) {
	udpAddress := &net.UDPAddr{}
	if address != nil {
		if !address.IsValid() {
			return nil, ErrInvalidAddress
		}
		udpAddress = net.UDPAddrFromAddrPort(*address)
	}

	conn, err := net.ListenUDP("udp", udpAddress)
	if err != nil {
		return nil, err
	}

	_ = conn.SetReadBuffer(256 * 1024)
	_ = conn.SetWriteBuffer(256 * 1024)

	err = setSocketNonblock(conn)
	if err != nil {
		_ = conn.Close()
		return nil, err
	}

	transport := &udpTransport{
		conn: conn,
	}
	return transport, nil
}

func (t *udpTransport) ReadPacket(buffer []byte, timeout time.Duration) (int, Address, bool, error) {
	if timeout <= 0 {
		return readPacketNonblocking(t.conn, buffer)
	}
	return readPacketWithDeadline(t.conn, buffer, timeout)
}

func readPacketWithDeadline(conn *net.UDPConn, buffer []byte, timeout time.Duration) (int, Address, bool, error) {
	deadline := time.Now().Add(timeout)
	err := conn.SetReadDeadline(deadline)
	if err != nil {
		return 0, Address{}, false, err
	}

	count, address, err := conn.ReadFromUDPAddrPort(buffer)
	if err != nil {
		if errors.Is(err, os.ErrDeadlineExceeded) {
			return 0, Address{}, false, nil
		}
		if errors.Is(err, net.ErrClosed) {
			return 0, Address{}, false, ErrClosed
		}
		return 0, Address{}, false, err
	}

	return count, unmapAddress(address), true, nil
}

func (t *udpTransport) WritePacket(buffer []byte, address Address) error {
	if !address.IsValid() {
		return ErrInvalidAddress
	}

	address = unmapAddress(address)
	udpAddress := net.UDPAddrFromAddrPort(address)
	count, err := t.conn.WriteToUDPAddrPort(buffer, udpAddress.AddrPort())
	if err != nil {
		if errors.Is(err, net.ErrClosed) {
			return ErrClosed
		}
		return err
	}
	if count != len(buffer) {
		return io.ErrShortWrite
	}
	return nil
}

func (t *udpTransport) LocalAddress() Address {
	address, ok := t.conn.LocalAddr().(*net.UDPAddr)
	if !ok {
		return Address{}
	}
	return unmapAddress(address.AddrPort())
}

func unmapAddress(address Address) Address {
	return netip.AddrPortFrom(address.Addr().Unmap(), address.Port())
}

func (t *udpTransport) Close() error {
	err := t.conn.Close()
	if errors.Is(err, net.ErrClosed) {
		return nil
	}
	return err
}
