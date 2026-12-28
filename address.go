package enetgo

import "net/netip"

// Address is an IP address and UDP port.
type Address = netip.AddrPort

// AddressFrom returns an Address for ip and port.
func AddressFrom(ip netip.Addr, port uint16) Address {
	return netip.AddrPortFrom(ip, port)
}
