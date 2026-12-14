package measurement

import "time"

// meter counts transferred bytes and excludes an optional warm-up period.
// It is used by the receiver in both directions (Client for download, Target for upload),
// so the rule is identical:
//
//	result = bytes after the mark / (last byte time - mark time)
//
// The mark is the first add at or after start+warmup. With warmup 0 the mark is the start.
type meter struct {
	warmup time.Duration

	start     time.Time
	markTime  time.Time
	markBytes int64
	bytes     int64
	last      time.Time
}

func newMeter(warmup time.Duration) *meter {
	return &meter{warmup: warmup}
}

// begin sets the start of the measurement.
func (m *meter) begin(t time.Time) {
	m.start = t
	if m.warmup <= 0 {
		m.markTime = t
	}
}

// beginWithFirst starts the measurement at the first received chunk (receiver in both directions: the clock
// starts at the first body byte). That chunk arrived before "now", so it always belongs to
// warm-up, also with warmup 0; otherwise it would be counted with no elapsed time.
func (m *meter) beginWithFirst(n int, now time.Time) {
	m.begin(now)
	m.add(n, now)
	if m.markTime.Equal(now) {
		m.markBytes = m.bytes
	}
}

func (m *meter) started() bool { return !m.start.IsZero() }

// measuring reports whether the warm-up has ended (the measured part has begun).
func (m *meter) measuring() bool { return !m.markTime.IsZero() }

// add records n bytes received at time now.
func (m *meter) add(n int, now time.Time) {
	m.bytes += int64(n)
	m.last = now
	if m.markTime.IsZero() && now.Sub(m.start) >= m.warmup {
		// bytes of this chunk arrived before "now", so they still belong to warm-up
		m.markTime = now
		m.markBytes = m.bytes
	}
}

// result returns throughput after warm-up and the warm-up totals.
// When warm-up never ended, everything received is reported as warm-up and Bytes/Elapsed are 0.
func (m *meter) result() Throughput {
	if m.markTime.IsZero() {
		t := Throughput{WarmupBytes: m.bytes}
		if !m.last.IsZero() {
			t.WarmupElapsed = m.last.Sub(m.start)
		}
		return t
	}
	t := Throughput{WarmupBytes: m.markBytes, WarmupElapsed: m.markTime.Sub(m.start)}
	if m.last.After(m.markTime) {
		t.Bytes = m.bytes - m.markBytes
		t.Elapsed = m.last.Sub(m.markTime)
	}
	return t
}
