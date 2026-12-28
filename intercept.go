package enetgo

// InterceptFunc observes a raw datagram before protocol processing. Returning
// true consumes the datagram and prevents normal protocol handling. The
// datagram must not be retained or modified.
type InterceptFunc func(from Address, datagram []byte) bool
