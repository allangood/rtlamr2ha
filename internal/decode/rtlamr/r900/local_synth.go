// Local addition (not upstream rtlamr): lets internal/iqsynth build valid R900
// packets from outside this package. See internal/decode/rtlamr/README.md.

package r900

// WithChecksum returns a copy of r900 whose Reed-Solomon parity matches its
// fields, so SymMap encodes a packet the parser accepts.
func (r900 R900) WithChecksum() R900 {
	r900.checksum = r900.GenCRC()
	return r900
}
