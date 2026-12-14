// Package gpio translates active button levels into individual presses.
package gpio

import "time"

type Button int

const (
	None Button = iota
	Plus
	Minus
	OK
)

type Lines interface {
	Values([]int) error
	Close() error
}

// Buttons requires a stable release before the first press and between
// presses. A button already held on startup cannot authorize a payment.
type Buttons struct {
	candidate [3]int
	since     time.Time
	armed     bool
}

// Sample takes logical levels in plus, minus, OK order.
func (b *Buttons) Sample(now time.Time, levels [3]int) Button {
	if b.since.IsZero() || levels != b.candidate {
		b.candidate, b.since = levels, now
		return None
	}
	if now.Sub(b.since) < 30*time.Millisecond {
		return None
	}
	if levels == [3]int{} {
		b.armed = true
		return None
	}
	if !b.armed {
		return None
	}
	b.armed = false
	switch levels {
	case [3]int{1, 0, 0}:
		return Plus
	case [3]int{0, 1, 0}:
		return Minus
	case [3]int{0, 0, 1}:
		return OK
	default:
		// Ambiguous presses must also be released before trying again.
		return None
	}
}
