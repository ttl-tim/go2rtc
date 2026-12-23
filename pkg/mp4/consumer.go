package mp4

import (
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/AlexxIT/go2rtc/pkg/aac"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/h264"
	"github.com/AlexxIT/go2rtc/pkg/h265"
	"github.com/AlexxIT/go2rtc/pkg/transcode"
	"github.com/pion/rtp"
)

type Consumer struct {
	core.Connection
	wr    *core.WriteBuffer
	muxer *Muxer
	mu    sync.Mutex
	start atomic.Bool // set by the first keyframe, read by every track

	video      *core.Sender // the first video track, nil without video
	videoTrack byte
	fastStart  bool   // video started from the receiver's GOP cache
	replayEnd  uint64 // video DTS where the replay ended, valid if replayDone
	replayDone bool
	firstVideo time.Time // when the first video frame was muxed
	replayed   int       // cached frames muxed before the first live one
	reported   bool

	// OnVideoStart, if set, is called once, with c.mu locked, when the first
	// live video frame is muxed: first is when the first video frame (cached
	// or live) was muxed, replayed is how many cached frames came before.
	OnVideoStart func(first time.Time, replayed int) `json:"-"`

	// Behind, if set, says how long the player needs to read what was sent to
	// it (internal/api/ws measures it with pings). From SkipBehind on, the
	// consumer drops what it would send and resumes at the first keyframe
	// after the player has caught up, with a continuous timeline: the player
	// is live again without having to seek. Set it before AddTrack.
	Behind func() time.Duration `json:"-"`

	skipping  bool
	skipStart time.Time
	skips     int
	skipped   time.Duration

	// FastStart makes the first video track start from the receiver's GOP
	// cache (core.GOPCache), for live players (MSE). Set it before AddTrack.
	FastStart bool `json:"-"`

	Rotate int `json:"-"`
	ScaleX int `json:"-"`
	ScaleY int `json:"-"`
}

func NewConsumer(medias []*core.Media) *Consumer {
	if medias == nil {
		// default local medias
		medias = []*core.Media{
			{
				Kind:      core.KindVideo,
				Direction: core.DirectionSendonly,
				Codecs: []*core.Codec{
					{Name: core.CodecH264},
					{Name: core.CodecH265},
				},
			},
			{
				Kind:      core.KindAudio,
				Direction: core.DirectionSendonly,
				Codecs: []*core.Codec{
					{Name: core.CodecAAC},
				},
			},
		}
	}

	// AAC and FLAC without a sample rate describe output capabilities.
	// Allow native encoding when no compatible source codec can be copied.
	for _, media := range medias {
		if media.Kind != core.KindAudio {
			continue
		}
		for _, codec := range media.Codecs {
			if (codec.Name == core.CodecFLAC || codec.Name == core.CodecAAC) && codec.ClockRate == 0 {
				media.AllowTranscode = true
				break
			}
		}
	}

	wr := core.NewWriteBuffer(nil)
	return &Consumer{
		Connection: core.Connection{
			ID:         core.NewID(),
			FormatName: "mp4",
			Medias:     medias,
			Transport:  wr,
		},
		muxer: &Muxer{},
		wr:    wr,
	}
}

func (c *Consumer) AddTrack(media *core.Media, dst *core.Codec, track *core.Receiver) error {
	trackID := byte(len(c.Senders))

	codec := track.Codec.Clone()
	handler := core.NewSender(media, codec)

	switch track.Codec.Name {
	case core.CodecH264:
		handler.Handler = func(packet *rtp.Packet) {
			if !c.start.Load() {
				if !h264.IsKeyframe(packet.Payload) {
					return
				}
				c.start.Store(true)
			}

			// important to use Mutex because right fragment order
			c.mu.Lock()
			if c.skip(handler, h264.IsKeyframe(packet.Payload)) {
				c.mu.Unlock()
				return
			}
			b := c.videoPayload(handler, trackID, packet)
			c.write(b)
			c.mu.Unlock()
		}
		c.addVideo(handler, trackID)

		if track.Codec.IsRTP() {
			handler.Handler = h264.RTPDepay(track.Codec, handler.Handler)
		} else {
			handler.Handler = h264.RepairAVCC(track.Codec, handler.Handler)
		}

	case core.CodecH265:
		handler.Handler = func(packet *rtp.Packet) {
			if !c.start.Load() {
				if !h265.IsKeyframe(packet.Payload) {
					return
				}
				c.start.Store(true)
			}

			// important to use Mutex because right fragment order
			c.mu.Lock()
			if c.skip(handler, h265.IsKeyframe(packet.Payload)) {
				c.mu.Unlock()
				return
			}
			b := c.videoPayload(handler, trackID, packet)
			c.write(b)
			c.mu.Unlock()
		}
		c.addVideo(handler, trackID)

		if track.Codec.IsRTP() {
			handler.Handler = h265.RTPDepay(track.Codec, handler.Handler)
		} else {
			handler.Handler = h265.RepairAVCC(track.Codec, handler.Handler)
		}

	default:
		handler.Handler = func(packet *rtp.Packet) {
			if !c.start.Load() {
				return
			}

			// important to use Mutex because right fragment order
			c.mu.Lock()
			// Wait for the video, including its cached GOP: audio is live.
			if c.video != nil && c.video.Replaying() || c.skipping {
				c.mu.Unlock()
				return
			}
			if c.fastStart {
				// Start audio where the replayed video caught up with live,
				// not later: live video muxed since then would leave the
				// start of the timeline without audio (a gap Safari may not
				// skip) and would not improve A/V sync.
				c.markReplayEnd()
				c.muxer.SyncTrack(trackID, c.videoTrack, c.replayEnd)
			}
			b := c.muxer.GetPayload(trackID, packet)
			if n, err := c.wr.Write(b); err == nil {
				c.Send += n
			}
			c.mu.Unlock()
		}

		src := track.Codec
		if dst == nil || dst.Name == core.CodecAny || dst.Name == core.CodecAll {
			dst = src
		}

		// MP4 uses FLAC to carry PCM, G.711 and G.722 audio.
		// Preserve the source sample rate and channel count.
		switch dst.Name {
		case core.CodecG722, core.CodecPCM, core.CodecPCML, core.CodecPCMA, core.CodecPCMU:
			dst = &core.Codec{Name: core.CodecFLAC}
		}

		// Copy supported audio codecs without reencoding. AAC needs raw
		// access units in MP4, so remove RTP packetization if necessary.
		if transcode.CanCopy(dst, src) {
			switch src.Name {
			case core.CodecAAC:
				if src.IsRTP() {
					handler.Handler = aac.RTPDepay(src, handler.Handler)
				}
			case core.CodecOpus, core.CodecMP3: // no changes
			default:
				handler.Handler = nil
			}
			break
		}

		// Resolve the requested output to a concrete AAC or FLAC format.
		out := transcode.OutputCodec(dst, src)
		if out == nil {
			return errors.New("mp4: unsupported audio conversion")
		}

		// Update the cloned codec in place: the sender already references it,
		// and the muxer must describe the encoded audio, not the input.
		*codec = *out
		// MP4 stores raw AAC access units, never RTP AU headers.
		if codec.Name == core.CodecAAC {
			codec.PayloadType = core.PayloadTypeRAW
		}
		handler.Handler = transcode.Handler(codec, src, handler.Handler)
	}

	if handler.Handler == nil {
		s := "mp4: unsupported codec: " + track.Codec.String()
		println(s)
		return errors.New(s)
	}

	// A sender with a cached GOP writes to the muxer as soon as it starts,
	// while the next AddTrack may still be adding tracks.
	c.mu.Lock()
	c.muxer.AddTrack(codec)
	c.mu.Unlock()

	handler.HandleRTP(track)
	c.Senders = append(c.Senders, handler)

	return nil
}

// addVideo makes the first video track start from the GOP cache (core.GOPCache).
func (c *Consumer) addVideo(handler *core.Sender, trackID byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.video != nil {
		return
	}
	handler.ReplayGOP = c.FastStart
	c.video = handler
	c.videoTrack = trackID
}

// videoPayload gives cached frames a minimal duration, so the player shows the
// keyframe at once and then catches up with live, instead of playing the
// cached GOP in real time and staying up to one GOP behind.
// Call it with c.mu locked.
func (c *Consumer) videoPayload(handler *core.Sender, trackID byte, packet *rtp.Packet) []byte {
	if handler == c.video {
		if c.firstVideo.IsZero() {
			c.firstVideo = time.Now()
		}
		if handler.Replaying() {
			c.fastStart = true
			c.replayed++
			return c.muxer.GetPayloadFast(trackID, packet)
		}
		if c.fastStart {
			c.markReplayEnd()
		}
		if !c.reported {
			c.reported = true
			if c.OnVideoStart != nil {
				c.OnVideoStart(c.firstVideo, c.replayed)
			}
		}
	}
	return c.muxer.GetPayload(trackID, packet)
}

// Live sync thresholds for Behind: start dropping past SkipBehind, resume at
// a keyframe once below ResumeBehind.
var (
	SkipBehind   = time.Second
	ResumeBehind = 300 * time.Millisecond
)

// skip reports whether to drop this video frame to let the player catch up.
// Call it with c.mu locked.
func (c *Consumer) skip(handler *core.Sender, keyframe bool) bool {
	if c.Behind == nil || handler != c.video || handler.Replaying() {
		return false
	}
	behind := c.Behind()
	if !c.skipping {
		if behind < SkipBehind {
			return false
		}
		c.skipping = true
		c.skipStart = time.Now()
		c.skips++
		return true
	}
	if !keyframe || behind >= ResumeBehind {
		return true
	}
	c.skipping = false
	c.skipped += time.Since(c.skipStart)
	c.muxer.Resync()
	return false
}

// ChunkSize splits what a live player (FastStart) is sent into WebSocket
// messages of at most this size. Players append each message as it arrives,
// and appending is how they tell a slow stream from a stalled one: unsplit,
// a 1 MB 4K keyframe on a 3 Mbps link is 3 s without a sign of life.
var ChunkSize = 32 << 10

// write sends b, split by ChunkSize for a live player. Call with c.mu locked.
func (c *Consumer) write(b []byte) {
	for len(b) > 0 {
		n := len(b)
		if c.FastStart && n > ChunkSize {
			n = ChunkSize
		}
		m, err := c.wr.Write(b[:n])
		c.Send += m
		if err != nil {
			return
		}
		b = b[n:]
	}
}

// Skips returns how many times the consumer dropped media to let the player
// catch up, and for how long in all.
func (c *Consumer) Skips() (int, time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	d := c.skipped
	if c.skipping {
		d += time.Since(c.skipStart)
	}
	return c.skips, d
}

// markReplayEnd records the video DTS once, when the first live video frame
// or the first audio frame after the replay is muxed. Call with c.mu locked.
func (c *Consumer) markReplayEnd() {
	if !c.replayDone {
		c.replayDone = true
		c.replayEnd = c.muxer.dts[c.videoTrack]
	}
}

func (c *Consumer) WriteTo(wr io.Writer) (int64, error) {
	if len(c.Senders) == 1 && c.Senders[0].Codec.IsAudio() {
		c.start.Store(true)
	}

	init, err := c.muxer.GetInit()
	if err != nil {
		return 0, err
	}

	if c.Rotate != 0 {
		PatchVideoRotate(init, c.Rotate)
	}
	if c.ScaleX != 0 && c.ScaleY != 0 {
		PatchVideoScale(init, c.ScaleX, c.ScaleY)
	}

	if _, err = wr.Write(init); err != nil {
		return 0, err
	}

	return c.wr.WriteTo(wr)
}
