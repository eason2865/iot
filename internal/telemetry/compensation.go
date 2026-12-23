package telemetry

import "time"

const (
	MaxClaimSize    = 128
	maxForwardPages = 8
	headInterval    = 30 * time.Second
)

// ScanCursor periodically checks for expired leases behind the forward scan.
// A head probe never discards forward progress when older leases expire.
type ScanCursor struct {
	after    int64
	pages    int
	nextHead time.Time
}

func (c *ScanCursor) Start(now time.Time) (after int64, probe bool) {
	if c.after != 0 && (c.pages >= maxForwardPages || !now.Before(c.nextHead)) {
		return 0, true
	}
	if c.after == 0 {
		c.nextHead = now.Add(headInterval)
	}
	return c.after, false
}

// Finish returns whether the worker should continue without the idle delay.
func (c *ScanCursor) Finish(now time.Time, probe bool, next int64, empty bool) bool {
	if probe {
		c.nextHead = now.Add(headInterval)
		c.pages = 0
		return true
	}
	if empty {
		*c = ScanCursor{}
		return false
	}
	c.after = next
	c.pages++
	return true
}
