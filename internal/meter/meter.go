// Package meter defines a decoded meter reading, independent of the radio
// protocol it came from.
package meter

import (
	"strconv"
	"strings"
	"time"
)

// Protocol names, as used in configuration (rtlamr -msgtype names).
const (
	SCM     = "scm"
	SCMPlus = "scm+"
	IDM     = "idm"
	NetIDM  = "netidm"
	R900    = "r900"
	R900BCD = "r900bcd"
)

// Protocols lists every supported protocol in canonical order.
var Protocols = []string{SCM, SCMPlus, IDM, NetIDM, R900, R900BCD}

// ListenProtocols are decoded in listen mode. IDM/NetIDM and R900/R900BCD
// share a frame format, so each packet would show up twice if both were
// enabled; this is the same set rtlamr uses for -msgtype=all.
var ListenProtocols = []string{SCM, SCMPlus, IDM, R900}

// Reading is one decoded transmission from a meter.
type Reading struct {
	MeterID     string // decimal meter/endpoint ID
	Protocol    string // one of the protocol constants
	MsgType     string // rtlamr message type name, e.g. "SCM+"
	Consumption uint64 // raw counter, unformatted
	Time        time.Time

	// Checksum identifies the transmission's content: an unchanged checksum
	// from the same meter means a repeated, identical message.
	Checksum []byte

	// Attributes are the protocol-specific fields, without the meter ID and
	// consumption (same shape rtlamr2mqtt published as attributes).
	Attributes map[string]any
}

// Format renders a raw consumption value with a format such as "######.###":
// each '#' is one digit, zero-padded on the left. If the value has more
// digits than the format has '#', the integer part grows so decimals stay in
// place. Other characters are kept as they are. An empty format returns the
// plain integer.
func Format(value uint64, format string) string {
	if format == "" {
		return strconv.FormatUint(value, 10)
	}
	placeholders := strings.Count(format, "#")
	digits := strconv.FormatUint(value, 10)
	if len(digits) < placeholders {
		digits = strings.Repeat("0", placeholders-len(digits)) + digits
	}
	format = strings.Repeat("#", len(digits)-placeholders) + format

	var b strings.Builder
	next := 0
	for _, r := range format {
		if r == '#' {
			b.WriteByte(digits[next])
			next++
		} else {
			b.WriteRune(r)
		}
	}
	return b.String()
}
