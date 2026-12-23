package ws

import (
	"testing"
	"time"
)

func TestLagMeter(t *testing.T) {
	var m lagMeter
	const ms = int64(time.Millisecond)

	if m.behind(0) != 0 {
		t.Fatal("behind before any ping")
	}

	p1 := m.next(1000 * ms)
	m.written(true)
	if m.next(1000*ms) == nil {
		t.Fatal("second ping refused while the first is unanswered")
	}
	m.written(true)

	// No pong yet: the client may never answer, so it is not behind.
	if got := m.behind(2500 * ms); got != 0 {
		t.Fatalf("behind %v before any pong, want 0", got)
	}

	m.pong(p1, 1100*ms) // RTT 100 ms, the network
	m.pong(p1, 1100*ms) // repeated: ignored
	m.pong([]byte{1}, 1100*ms)

	// The second ping (same send time) went with the first.
	if got := m.behind(1100 * ms); got != 0 {
		t.Fatalf("behind %v after the pong, want 0", got)
	}

	// Unanswered for 1.5 s: at least that far behind (minus the 100 ms RTT).
	p2 := m.next(1200 * ms)
	m.written(true)
	if got := m.behind(2700 * ms); got != 1400*time.Millisecond {
		t.Fatalf("behind %v, want 1.4s", got)
	}
	m.pong(p2, 1300*ms)

	p3 := m.next(2000 * ms)
	m.written(true)
	m.pong(p3, 2900*ms) // RTT 900 ms: 800 ms of queue
	if got := m.behind(2900 * ms); got != 800*time.Millisecond {
		t.Fatalf("behind %v, want 800ms", got)
	}

	// A ping stuck behind a blocked write counts from when it was asked for.
	if m.next(3000*ms) == nil {
		t.Fatal("ping refused")
	}
	if got := m.behind(5000 * ms); got != 1900*time.Millisecond {
		t.Fatalf("behind %v while writing, want 1.9s", got)
	}
	m.written(false)
	if len(m.pending) != 0 {
		t.Fatal("failed ping recorded")
	}
}

func TestLagMeterLimitsPending(t *testing.T) {
	var m lagMeter
	for i := 0; i < maxPendingPings; i++ {
		if m.next(int64(i+1)) == nil {
			t.Fatal("refused")
		}
		m.written(true)
	}
	if m.next(100) != nil {
		t.Fatal("more than maxPendingPings unanswered")
	}
}

// The first ping is written by StartLagMeter itself, before the caller sends
// any media, so it measures the network and not a queue.
func TestStartLagMeterPingsAtOnce(t *testing.T) {
	var pings int
	tr := &Transport{ping: func([]byte) error { pings++; return nil }}
	tr.StartLagMeter(time.Hour)
	if pings != 1 {
		t.Fatalf("%d pings on start, want 1", pings)
	}
	tr.Close()
}
