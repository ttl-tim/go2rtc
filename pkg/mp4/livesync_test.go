package mp4

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/aac"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/pion/rtp"
)

// A player that falls behind gets nothing (video or audio) until it has caught
// up, then video resumes at a keyframe with a continuous timeline.
func TestConsumerLiveSyncSkipsToKeyframe(t *testing.T) {
	audioCodec := aac.ConfigToCodec(aac.EncodeConfig(aac.TypeAACLC, 48000, 1, false))
	video := core.NewReceiver(nil, &core.Codec{Name: core.CodecH264, ClockRate: 90000, PayloadType: 96})
	audio := core.NewReceiver(nil, audioCodec)

	var behind atomic.Int64
	c := NewConsumer(nil)
	c.FastStart = true
	c.Behind = func() time.Duration { return time.Duration(behind.Load()) }
	defer c.Stop()
	if err := c.AddTrack(c.Medias[0], nil, video); err != nil {
		t.Fatal(err)
	}
	if err := c.AddTrack(c.Medias[1], audioCodec, audio); err != nil {
		t.Fatal(err)
	}

	idr := []byte{0x65, 0x88, 0x84, 0x00}
	p := []byte{0x41, 0x9a, 0x02, 0x00}
	var seq uint16
	var ts uint32 = 3000
	send := func(payload []byte) {
		video.Input(&rtp.Packet{Header: rtp.Header{Marker: true, SequenceNumber: seq, Timestamp: ts}, Payload: payload})
		seq++
		ts += 3000
	}
	sendAudio := func() { audio.Input(&rtp.Packet{Payload: []byte{0x21, 0x10}}) }
	settle := func() { time.Sleep(30 * time.Millisecond) }
	state := func() (uint32, uint64, uint64) {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.muxer.index, c.muxer.dts[0], c.muxer.dts[1]
	}

	send(idr)
	send(p)
	send(p)
	settle()
	sendAudio()
	settle()
	i0, v0, a0 := state()
	if i0 != 4 {
		t.Fatalf("muxed %d samples, want 4", i0)
	}

	behind.Store(int64(2 * time.Second))
	send(p)
	settle()
	sendAudio()
	send(idr) // still behind: dropped too
	settle()
	if i, _, _ := state(); i != i0 {
		t.Fatalf("muxed %d samples while behind", i-i0)
	}

	behind.Store(0)
	send(p) // caught up, but not a keyframe
	settle()
	sendAudio()
	settle()
	if i, _, _ := state(); i != i0 {
		t.Fatalf("resumed before a keyframe")
	}
	send(idr)
	settle()
	send(p)
	settle()
	sendAudio()
	settle()

	i, v, a := state()
	if i != i0+3 {
		t.Fatalf("muxed %d samples after resuming, want 3", i-i0)
	}
	const minDuration = 90000/1000 + 1
	if v-v0 != minDuration+3000 {
		t.Fatalf("video timeline advanced %d, want %d: a hole or hold", v-v0, minDuration+3000)
	}
	if a-a0 != 1024 {
		t.Fatalf("audio timeline advanced %d, want 1024", a-a0)
	}
	if n, d := c.Skips(); n != 1 || d <= 0 {
		t.Fatalf("skips %d %v", n, d)
	}
}

// Replayed frames are never dropped, whatever Behind says.
func TestConsumerLiveSyncKeepsReplay(t *testing.T) {
	prev := core.GOPCache
	core.GOPCache = true
	defer func() { core.GOPCache = prev }()

	video := core.NewReceiver(nil, &core.Codec{Name: core.CodecH264, ClockRate: 90000, PayloadType: 96})
	var ts uint32
	for i, payload := range [][]byte{{0x65, 0x88, 0x84, 0x00}, {0x41, 0x9a, 0x02, 0x00}, {0x41, 0x9a, 0x02, 0x00}} {
		ts += 3000
		video.Input(&rtp.Packet{Header: rtp.Header{Marker: true, SequenceNumber: uint16(i), Timestamp: ts}, Payload: payload})
	}

	c := NewConsumer(nil)
	c.FastStart = true
	c.Behind = func() time.Duration { return time.Hour }
	defer c.Stop()
	if err := c.AddTrack(c.Medias[0], nil, video); err != nil {
		t.Fatal(err)
	}
	time.Sleep(30 * time.Millisecond)
	c.mu.Lock()
	n := c.muxer.index
	c.mu.Unlock()
	if n != 3 {
		t.Fatalf("muxed %d of 3 replayed frames", n)
	}
}

// Without Behind nothing is ever dropped.
func TestConsumerNoLiveSync(t *testing.T) {
	video := core.NewReceiver(nil, &core.Codec{Name: core.CodecH264, ClockRate: 90000, PayloadType: 96})
	c := NewConsumer(nil)
	defer c.Stop()
	if err := c.AddTrack(c.Medias[0], nil, video); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 5; i++ {
		payload := []byte{0x41, 0x9a, 0x02, 0x00}
		if i == 0 {
			payload = []byte{0x65, 0x88, 0x84, 0x00}
		}
		video.Input(&rtp.Packet{Header: rtp.Header{Marker: true, SequenceNumber: uint16(i), Timestamp: uint32(i+1) * 3000}, Payload: payload})
	}
	time.Sleep(30 * time.Millisecond)
	if n, _ := c.Skips(); n != 0 {
		t.Fatal("skipped without Behind")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.muxer.index != 5 {
		t.Fatalf("muxed %d of 5", c.muxer.index)
	}
}

type sizeRecorder struct {
	mu    sync.Mutex
	sizes []int
}

func (r *sizeRecorder) Write(b []byte) (int, error) {
	r.mu.Lock()
	r.sizes = append(r.sizes, len(b))
	r.mu.Unlock()
	return len(b), nil
}

// A live player gets a large fragment as several messages, so it sees data
// arriving while a big keyframe crawls over a slow link.
func TestConsumerChunksLivePlayerWrites(t *testing.T) {
	for _, fast := range []bool{true, false} {
		c := NewConsumer(nil)
		c.FastStart = fast
		rec := &sizeRecorder{}
		go c.WriteTo(rec)
		time.Sleep(10 * time.Millisecond)
		rec.mu.Lock()
		before := len(rec.sizes) // whatever WriteTo flushes first
		rec.mu.Unlock()

		c.mu.Lock()
		c.write(make([]byte, 2*ChunkSize+100))
		c.mu.Unlock()
		time.Sleep(30 * time.Millisecond)
		c.Stop()

		rec.mu.Lock()
		sizes := append([]int(nil), rec.sizes[before:]...)
		rec.mu.Unlock()
		want := []int{ChunkSize, ChunkSize, 100}
		if !fast {
			want = []int{2*ChunkSize + 100}
		}
		if len(sizes) != len(want) {
			t.Fatalf("fast=%v: writes %v, want %v", fast, sizes, want)
		}
		for i := range want {
			if sizes[i] != want[i] {
				t.Fatalf("fast=%v: writes %v, want %v", fast, sizes, want)
			}
		}
	}
}
