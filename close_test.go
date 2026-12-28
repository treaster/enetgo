package enetgo

import (
	"net/netip"
	"testing"
	"time"
)

func TestHostClose(t *testing.T) {
	network := newFakeNetwork()
	clock := &fakeClock{now: time.Unix(21000, 0)}
	address := netip.MustParseAddrPort("127.0.0.1:10181")

	host := newTestHost(t, network, address, clock, HostConfig{
		PeerCount:  1,
		RandomSeed: 101,
	})

	err := host.Close()
	if err != nil {
		t.Fatalf("Close() error = %v", err)
	}
	err = host.Close()
	if err != nil {
		t.Fatalf("second Close() error = %v", err)
	}

	_, _, err = host.Service(0)
	if err != ErrClosed {
		t.Fatalf("Service() error = %v, want %v", err, ErrClosed)
	}
	_, _, err = host.CheckEvents()
	if err != ErrClosed {
		t.Fatalf("CheckEvents() error = %v, want %v", err, ErrClosed)
	}
	err = host.Flush()
	if err != ErrClosed {
		t.Fatalf("Flush() error = %v, want %v", err, ErrClosed)
	}
	_, err = host.Connect(address, 1, 0)
	if err != ErrClosed {
		t.Fatalf("Connect() error = %v, want %v", err, ErrClosed)
	}
}
