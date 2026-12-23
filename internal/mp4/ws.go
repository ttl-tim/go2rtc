package mp4

import (
	"errors"
	"time"

	"github.com/AlexxIT/go2rtc/internal/api"
	"github.com/AlexxIT/go2rtc/internal/api/ws"
	"github.com/AlexxIT/go2rtc/internal/streams"
	"github.com/AlexxIT/go2rtc/pkg/core"
	"github.com/AlexxIT/go2rtc/pkg/mp4"
)

func handlerWSMSE(tr *ws.Transport, msg *ws.Message) error {
	start := time.Now()
	stream, _ := streams.GetOrPatch(tr.Request.URL.Query())
	if stream == nil {
		return errors.New(api.StreamNotFound)
	}

	var medias []*core.Media
	if codecs := msg.String(); codecs != "" {
		log.Trace().Str("codecs", codecs).Msgf("[mp4] new WS/MSE consumer")
		medias = mp4.ParseCodecs(codecs, true)
	}

	cons := mp4.NewConsumer(medias)
	cons.FormatName = "mse/fmp4"
	cons.FastStart = true // start from the cached GOP, if core.GOPCache is on
	cons.WithRequest(tr.Request)
	// One line per viewer, to time a player from the server's side.
	cons.OnVideoStart = func(first time.Time, replayed int) {
		var codec string
		for _, s := range cons.Senders {
			if s.Codec.IsVideo() {
				codec = s.Codec.Name
				break
			}
		}
		now := time.Now()
		log.Info().Str("src", tr.Request.URL.Query().Get("src")).
			Str("codec", codec).Bool("gop_cache", core.GOPCache).
			Int("replayed", replayed).
			Float64("first_video_ms", ms(first.Sub(start))).
			Float64("live_ms", ms(now.Sub(start))).
			Str("remote", cons.RemoteAddr).Str("ua", cons.UserAgent).
			Msg("[mp4] mse video start")
	}

	if liveSync {
		// before AddConsumer: the meter's first ping must precede all media
		tr.StartLagMeter(lagPingInterval)
		cons.Behind = tr.Behind
	}

	if err := stream.AddConsumer(cons); err != nil {
		log.Debug().Err(err).Msg("[mp4] add consumer")
		return err
	}

	tr.Write(&ws.Message{Type: "mse", Value: mp4.ContentType(cons.Codecs())})

	go cons.WriteTo(tr.Writer())

	tr.OnClose(func() {
		stream.RemoveConsumer(cons)
		if liveSync {
			n, d := cons.Skips()
			log.Info().Str("src", tr.Request.URL.Query().Get("src")).
				Int("skips", n).Float64("skipped_ms", ms(d)).
				Float64("viewed_s", time.Since(start).Seconds()).
				Str("ua", cons.UserAgent).Msg("[mp4] mse viewer end")
		}
	})

	return nil
}

func handlerWSMP4(tr *ws.Transport, msg *ws.Message) error {
	stream, _ := streams.GetOrPatch(tr.Request.URL.Query())
	if stream == nil {
		return errors.New(api.StreamNotFound)
	}

	var medias []*core.Media
	if codecs := msg.String(); codecs != "" {
		log.Trace().Str("codecs", codecs).Msgf("[mp4] new WS/MP4 consumer")
		medias = mp4.ParseCodecs(codecs, false)
	}

	cons := mp4.NewKeyframe(medias)
	cons.WithRequest(tr.Request)

	if err := stream.AddConsumer(cons); err != nil {
		log.Error().Err(err).Caller().Send()
		return err
	}

	tr.Write(&ws.Message{Type: "mse", Value: mp4.ContentType(cons.Codecs())})

	go cons.WriteTo(tr.Writer())

	tr.OnClose(func() {
		stream.RemoveConsumer(cons)
	})

	return nil
}

func ms(d time.Duration) float64 {
	return float64(d.Microseconds()) / 1000
}
