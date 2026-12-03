package recorder

import "time"

// progressSample is the media time the current ffmpeg run had produced at one
// wall-clock instant.
type progressSample struct {
	at    time.Time
	media time.Duration
}

// progressWindow is the slow-stream watchdog's memory: how much audio (media
// time of complete ADTS frames) one ffmpeg run produced over the last window of
// wall-clock time. The stall watchdog only notices a run that writes nothing at
// all; a run that trickles a frame now and then (an origin that half-recovered
// from an outage) keeps resetting it while the recording loses minutes. Media
// time, not bytes, so the threshold does not depend on the stream's bitrate.
//
// Owned by the watchdog goroutine of one run: not safe for concurrent use.
type progressWindow struct {
	window  time.Duration
	samples []progressSample
}

// observe records the run's media time at now and reports, once the run is at
// least one window old, how much media time it produced over the last window
// (elapsed is that window's exact wall-clock length, ≥ window). Before that,
// full is false: the first window of a run is a grace period, because HLS
// normally needs a moment to buffer before it writes at real-time pace.
func (p *progressWindow) observe(now time.Time, media time.Duration) (produced, elapsed time.Duration, full bool) {
	p.samples = append(p.samples, progressSample{at: now, media: media})
	// Keep exactly one sample at least a window old: the baseline.
	for len(p.samples) > 1 && now.Sub(p.samples[1].at) >= p.window {
		p.samples = p.samples[1:]
	}
	base := p.samples[0]
	elapsed = now.Sub(base.at)
	if elapsed < p.window {
		return 0, elapsed, false
	}
	return media - base.media, elapsed, true
}

// tooSlow reports whether a run that produced produced media time over elapsed
// wall-clock time is below the minimum progress ratio.
func tooSlow(produced, elapsed time.Duration, ratio float64) bool {
	return ratio > 0 && float64(produced) < ratio*float64(elapsed)
}
