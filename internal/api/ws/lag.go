package ws

import (
	"encoding/binary"
	"sync"
	"time"
)

// lagMeter measures how far behind a client is. A ping is answered only after
// the client has read everything sent before it, through any proxy and buffer
// on the way, so its round trip minus the network round trip is the time the
// client needs to catch up.
type lagMeter struct {
	mu      sync.Mutex
	pending []int64 // send times (UnixNano) of written, unanswered pings, oldest first
	writing int64   // send time of a ping waiting to be written, 0 if none
	lastRTT time.Duration
	minRTT  time.Duration
}

const maxPendingPings = 8

// next returns the payload of the next ping and records when it was asked
// for, or nil if enough pings are already unanswered.
func (m *lagMeter) next(now int64) []byte {
	m.mu.Lock()
	defer m.mu.Unlock()
	if len(m.pending) >= maxPendingPings || m.writing != 0 {
		return nil
	}
	m.writing = now
	b := make([]byte, 8)
	binary.BigEndian.PutUint64(b, uint64(now))
	return b
}

// written records the outcome of writing the ping from next.
func (m *lagMeter) written(ok bool) {
	m.mu.Lock()
	if ok {
		m.pending = append(m.pending, m.writing)
	}
	m.writing = 0
	m.mu.Unlock()
}

func (m *lagMeter) pong(payload []byte, now int64) {
	if len(payload) != 8 {
		return // not one of ours
	}
	sent := int64(binary.BigEndian.Uint64(payload))

	m.mu.Lock()
	defer m.mu.Unlock()
	i := 0
	for i < len(m.pending) && m.pending[i] <= sent {
		i++
	}
	if i == 0 || m.pending[i-1] != sent {
		return // unknown or repeated
	}
	m.pending = m.pending[i:]
	rtt := time.Duration(now - sent)
	m.lastRTT = rtt
	if m.minRTT == 0 || rtt < m.minRTT {
		m.minRTT = rtt
	}
}

// behind is the last round trip, or the age of the oldest unanswered ping if
// that is longer, minus the shortest round trip seen. It is zero until the
// client has answered a ping: one that never does is not behind, only mute.
func (m *lagMeter) behind(now int64) time.Duration {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.minRTT == 0 {
		return 0
	}
	d := m.lastRTT
	oldest := m.writing
	if len(m.pending) > 0 && (oldest == 0 || m.pending[0] < oldest) {
		oldest = m.pending[0]
	}
	if oldest != 0 {
		if age := time.Duration(now - oldest); age > d {
			d = age
		}
	}
	if d -= m.minRTT; d < 0 {
		d = 0
	}
	return d
}
