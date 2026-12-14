package measurement

import (
	"sync"
	"time"
)

// watchdog calls fire once nothing called kick for idle. It starts unarmed: the first kick
// arms it, so a transfer is watched only once data flows (connection setup is bounded by the
// caller's deadline). Safe for concurrent use: the upload body is read on a transport goroutine.
type watchdog struct {
	idle time.Duration
	mu   sync.Mutex
	t    *time.Timer
	done bool
}

func newWatchdog(idle time.Duration, fire func()) *watchdog {
	w := &watchdog{idle: idle, t: time.AfterFunc(idle, fire)}
	w.t.Stop()
	return w
}

// kick (re)arms the watchdog for another idle period, unless it was stopped.
func (w *watchdog) kick() {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.done {
		w.t.Reset(w.idle)
	}
}

// stop disarms the watchdog for good; later kicks are ignored.
func (w *watchdog) stop() {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.done = true
	w.t.Stop()
}
