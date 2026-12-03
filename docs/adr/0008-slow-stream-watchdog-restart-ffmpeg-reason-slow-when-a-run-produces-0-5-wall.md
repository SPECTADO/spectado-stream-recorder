---
spoor_id: 9923e1ac-1eef-4963-be23-6d469b4d9470
adr: 8
title: 'Slow-stream watchdog: restart ffmpeg (reason "slow") when a run produces < 0.5× wall time of audio over a 2 min window; on by default'
status: proposed
date: 2026-12-02
deciders: [ladislav.soukup@gmail.com]
drafted_from: [m12]
tags: [watchdog, ffmpeg]
anchors: [internal/recorder/progress.go, internal/recorder/ffmpeg.go, internal/config/config.go]
---
# Slow-stream watchdog: restart ffmpeg (reason "slow") when a run produces < 0.5× wall time of audio over a 2 min window; on by default

## Context
A stream can keep delivering bytes while producing far less audio than real time, so the existing stall watchdog never fires. During the audio.lsaudio.eu outage, one stream ran for 7 minutes and produced about 15 seconds of audio. The owner decided to measure media time instead of bytes, since media time is independent of bitrate and measures what the recording actually loses.

## Decision
We will run a slow-stream watchdog alongside the stall watchdog. It samples the complete ADTS frames produced per second and kills ffmpeg with exit reason "slow" when output falls below 0.5× wall time over a 2-minute window. It is enabled by default.

## Consequences
- Recordings stuck at a trickle of output are restarted instead of silently losing most of their audio.
- Trade-off: a restart rejoins at the live edge, so the audio ffmpeg fell behind on is lost either way.
- Trade-off: the watchdog waits one full window before acting, so a stall is detected only after about two minutes of slow output.
- The ratio of 0.5 is conservative, so brief "skipping segments" recoveries do not trigger a restart.
- Operators can tune `FFMPEG_PROGRESS_WINDOW` (minimum 30s), `FFMPEG_MIN_PROGRESS_RATIO` (0 disables it), and the per-item `minProgressRatio`.
- Restarts are observable through the `ffmpeg_slow_restarts_total` metric and the session's `slowRestarts` counter.

## Alternatives considered
- A bytes-per-second threshold, rejected because it depends on bitrate.
