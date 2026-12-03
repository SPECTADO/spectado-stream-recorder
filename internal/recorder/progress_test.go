package recorder

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/spectado/stream-recorder/internal/metrics"
)

func TestProgressWindow(t *testing.T) {
	t0 := time.Unix(1_700_000_000, 0)
	p := progressWindow{window: 2 * time.Minute}

	// Grace period: nothing is judged before the run is one window old.
	for s := 0; s < 120; s++ {
		if _, _, full := p.observe(t0.Add(time.Duration(s)*time.Second), 0); full {
			t.Fatalf("full after %ds, want the first window to be a grace period", s)
		}
	}
	produced, elapsed, full := p.observe(t0.Add(120*time.Second), 0)
	if !full || produced != 0 || elapsed != 2*time.Minute {
		t.Fatalf("at 2m: produced=%v elapsed=%v full=%v", produced, elapsed, full)
	}
	if !tooSlow(produced, elapsed, 0.5) {
		t.Fatal("no audio over a full window must be too slow")
	}

	// From here the run produces audio at real-time pace: once the window
	// slides past the silent stretch, it is healthy again.
	media := time.Duration(0)
	for s := 121; s <= 240; s++ {
		media += time.Second
		produced, elapsed, full = p.observe(t0.Add(time.Duration(s)*time.Second), media)
	}
	if !full || elapsed != 2*time.Minute || produced != 2*time.Minute || tooSlow(produced, elapsed, 0.5) {
		t.Fatalf("real-time pace: produced=%v elapsed=%v full=%v", produced, elapsed, full)
	}
	if len(p.samples) > 122 {
		t.Fatalf("window keeps %d samples, want it bounded by the window", len(p.samples))
	}
}

func TestProgressWindowTrickle(t *testing.T) {
	// The case from production: ~15 s of audio over 7 min (de/hr/pt, 2026-12-02).
	t0 := time.Unix(1_700_000_000, 0)
	p := progressWindow{window: 2 * time.Minute}
	media := time.Duration(0)
	var slowAt time.Duration
	for s := 1; s <= 420 && slowAt == 0; s++ {
		if s%28 == 0 {
			media += time.Second // a frame burst now and then keeps the stall watchdog quiet
		}
		produced, elapsed, full := p.observe(t0.Add(time.Duration(s)*time.Second), media)
		if full && tooSlow(produced, elapsed, 0.5) {
			slowAt = time.Duration(s) * time.Second
		}
	}
	if slowAt == 0 || slowAt > 2*time.Minute+5*time.Second {
		t.Fatalf("trickle judged too slow at %v, want right after the 2m grace period", slowAt)
	}
}

func TestTooSlow(t *testing.T) {
	cases := []struct {
		produced, elapsed time.Duration
		ratio             float64
		want              bool
	}{
		{59 * time.Second, 2 * time.Minute, 0.5, true},
		{60 * time.Second, 2 * time.Minute, 0.5, false},
		{0, 2 * time.Minute, 0, false}, // 0 = off
		{3 * time.Minute, 2 * time.Minute, 1, false},
	}
	for _, c := range cases {
		if got := tooSlow(c.produced, c.elapsed, c.ratio); got != c.want {
			t.Errorf("tooSlow(%v, %v, %v) = %v, want %v", c.produced, c.elapsed, c.ratio, got, c.want)
		}
	}
}

// fakeFFmpegTrickle writes a fake ffmpeg that writes one ADTS frame (~23 ms of
// audio) every 0.3 s: data keeps arriving, so the stall watchdog stays quiet,
// but the run produces a fraction of real time.
func fakeFFmpegTrickle(t *testing.T, dir string) string {
	t.Helper()
	frame := filepath.Join(dir, "frame.bin")
	if err := os.WriteFile(frame, adtsStream(1), 0o644); err != nil {
		t.Fatal(err)
	}
	body := fmt.Sprintf(`#!/bin/sh
trap 'exit 0' INT TERM
while :; do
  cat %q || exit 0
  sleep 0.3
done
`, frame)
	p := filepath.Join(dir, "ffmpeg-trickle.sh")
	if err := os.WriteFile(p, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	return p
}

func newProgressManager(t *testing.T, ffmpeg func(*testing.T, string) string) *Manager {
	t.Helper()
	dir := t.TempDir()
	cfg := testConfig(dir, ffmpeg(t, dir))
	cfg.FFmpegProgressWindow = time.Second
	cfg.FFmpegMinProgressRatio = 0.5
	m := NewManager(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), metrics.New("test"), &fakeUploader{}, "test")
	m.SetRemuxer(newFakeRemuxer())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		m.Shutdown(ctx)
	})
	return m
}

// TestSlowStreamIsRestarted: a run that keeps writing, but far less audio than
// wall-clock time, is killed and restarted with reason "slow" — the stall
// watchdog never fires for it.
func TestSlowStreamIsRestarted(t *testing.T) {
	m := newProgressManager(t, fakeFFmpegTrickle)
	now := time.Now()
	m.SetSchedule(sched(item("a", now.Add(-time.Second), now.Add(time.Hour))))
	ar := m.activeFor("a")
	if ar == nil {
		t.Fatal("not started")
	}
	waitFor(t, 10*time.Second, "a slow restart", func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		return ar.s.SlowRestarts > 0 && len(ar.s.Exits) > 0
	})
	m.mu.Lock()
	exit, stalls := ar.s.Exits[0], ar.s.Stalls
	m.mu.Unlock()
	if exit.Reason != "slow" {
		t.Fatalf("exit reason = %q, want slow", exit.Reason)
	}
	if stalls != 0 {
		t.Fatalf("stalls = %d: a trickle must not look like a stall", stalls)
	}
	if n := counterValue(t, m, "recorder_ffmpeg_slow_restarts_total", nil); n < 1 {
		t.Fatalf("slow restart metric = %v", n)
	}
	if n := counterValue(t, m, "recorder_ffmpeg_exits_total", map[string]string{"reason": "slow"}); n < 1 {
		t.Fatalf("exits{reason=slow} = %v", n)
	}
}

// TestSlowStreamWatchdogOff: a per-item minProgressRatio of 0 turns the check
// off, and a stream at real-time pace never trips it.
func TestSlowStreamWatchdogOff(t *testing.T) {
	for name, ff := range map[string]func(*testing.T, string) string{
		"trickle, item override 0": fakeFFmpegTrickle,
		"healthy stream":           fakeFFmpegADTS,
	} {
		t.Run(name, func(t *testing.T) {
			m := newProgressManager(t, ff)
			now := time.Now()
			it := item("a", now.Add(-time.Second), now.Add(time.Hour))
			if name != "healthy stream" {
				off := 0.0
				it.MinProgressRatio = &off
			}
			m.SetSchedule(sched(it))
			ar := m.activeFor("a")
			if ar == nil {
				t.Fatal("not started")
			}
			time.Sleep(3 * time.Second) // three windows
			m.mu.Lock()
			defer m.mu.Unlock()
			if ar.s.SlowRestarts != 0 || ar.s.Restarts != 0 {
				t.Fatalf("slowRestarts=%d restarts=%d, want none", ar.s.SlowRestarts, ar.s.Restarts)
			}
		})
	}
}
