# spectado-stream-recorder

Records many live audio streams (HLS or Icecast/HTTP) in parallel — one `ffmpeg`
per stream — into a raw ADTS/AAC file per recording session, then remuxes it into
a single `.m4a` (AAC in an MP4/M4A container) and uploads it to Cloudflare R2 (or
any S3-compatible bucket) as **one object per recording**:
`/YYYY-MM-DD/{streamId}.m4a`. Designed to run ~100 concurrent recordings in one
container.

* Schedule is a JSON document fetched periodically from a URL (default every 60 s).
  A failed fetch never changes anything: the last known good schedule stays in force.
* A recording starts when an item's window opens and stops **only** when its
  (latest known) end time has passed or the item disappears from the list before its end.
* Crash/restart safe: unfinished recordings resume (appending to the same file),
  finished ones are uploaded, nothing is deleted before the upload is verified.
* Heartbeat, readiness, JSON state API and Prometheus metrics (recorder + system
  + container cgroup + per-stream ffmpeg CPU/RSS).
* Optional video companion (`RECORD_VIDEO=true`, off by default): a `.mp4` next
  to every `.m4a` under the same key — the source's video (stream-copied), or a
  static black picture for audio-only sources. The `.m4a` is unchanged. See
  [Video companion](#video-companion-record_video).
* Every uploaded recording also gets a `.json` metadata document under the same
  key (`/YYYY-MM-DD/{streamId}.json`) with the same facts as the object
  metadata and the MP4 tags, typed — see [Metadata document](#metadata-document-json).
  An optional `streamInfo` object from the schedule item (match, commentator,
  …) is copied into it as is.
* Optional eFabrica delivery (`EFABRICA_URL` + `EFABRICA_TOKEN`): after the
  object is stored in S3, the same file is also POSTed to the eFabrica document
  API, with its own retry schedule — see [eFabrica upload](#efabrica-upload).

## Breaking changes in 1.1.0

* **Output format is `.m4a`, not `.aac`.** Recording on disk is still raw ADTS
  (crash-safe append, resume, tail trimming), but the object uploaded to the
  bucket is remuxed AAC-in-MP4 (`ffmpeg -c:a copy`, `-f ipod`, `+faststart`).
  Raw ADTS carries no duration/index, so players and ffprobe had to *estimate*
  length from bit rate × size — every ID3 tag, VBR frame or restart overlap
  perturbed that estimate. The MP4 sample table gives an exact duration and
  sample-accurate seeking instead. See "Output files and object keys" below.
* **One object per recording, no playlist.** The bucket layout is now
  `{S3_PREFIX}{YYYY-MM-DD of the scheduled start in KEY_DATE_TZ}/{safeId}.m4a`
  (example: `2026-09-22/match-ro-jpOkle8Mp0.m4a`). There is no more
  `index.m3u8`, no folder-per-recording and no byte-range segments; multiple
  sessions of the same recording (rotation, an extension after the end, a
  removed-and-re-added item) are merged into that single object instead of
  being listed as separate playlist entries.
* **Explicit schedule `key` now names the object itself**, not a folder:
  `{S3_PREFIX}{trim(key,"/")}.m4a` (the `.m4a` suffix is not duplicated if the
  key already ends with it, case-insensitively).
* **In-band ID3 wall-clock tags are gone.** `CLOCK_ID3_INTERVAL` is removed
  (setting it now only logs a startup warning); the wall clock is carried in
  MP4 metadata instead (`creation_time`, and a machine-readable `description`
  JSON table — see below). `CLOCK_PDT_LOOKUP` is unchanged and still anchors
  each run's wall clock.
* The `playlist` field is gone from `/api/state` / `/api/recordings`; new
  fields `outputFile`, `remuxFailures` and `transcoded` were added.
* Upgrading in place: sessions left over from 1.0.x with a `.aac` key are
  recomputed to the new `.m4a` key and continue normally; the old-layout `.aac`
  object, if one was already uploaded, stays in the bucket untouched.

---

## Contents

1. [How it works](#how-it-works)
2. [Quick start (docker compose)](#quick-start-docker-compose)
3. [Schedule document](#schedule-document)
4. [Recording rules](#recording-rules)
5. [Output files and object keys](#output-files-and-object-keys)
6. [Configuration](#configuration)
7. [HTTP API](#http-api)
8. [Prometheus metrics](#prometheus-metrics)
9. [Deployment notes](#deployment-notes)
10. [CI / image tags](#ci--image-tags)
11. [Development](#development)
12. [Troubleshooting](#troubleshooting)

---

## How it works

```
 schedule URL ──poll──▶ Manager ──reconcile (1 s)──▶ per-item session
                          │                              │
                          │   sidecar <session>.json     ├─ supervisor goroutine
                          │   (state, bytes, key, …)     │    └─ ffmpeg … -f adts pipe:1 ──▶ append <session>.aac
                          │                              │       (restart with backoff, stall + slow watchdogs)
                          └─ finalize ─▶ upload queue ──▶ remux (ffmpeg -c:a copy → .m4a) ──▶ S3/R2 (conditional
                                                            (transcode fallback if the           write, verified) ─▶
                                                             stream params changed mid-file)      delete local file
```

* **One process per stream.** `ffmpeg` reads the source (HLS or Icecast) and writes
  raw ADTS/AAC to stdout; the recorder appends it to the session file. ADTS frames
  are self-contained, so the file is playable at any moment and survives crashes.
* **Copy when possible.** With `AUDIO_CODEC=auto` the source is probed once; AAC
  sources are stream-copied (no re-encode, ~0 CPU), everything else (MP3, Vorbis, …)
  is transcoded to AAC at `AUDIO_BITRATE`. If copy produces no data twice in a row
  the session falls back to transcoding.
* **Sidecar per session.** Every recording session is described by a small JSON
  file next to the audio (`/data/recordings/<id>/<session>.json`). It is the
  source of truth after a restart: unfinished sessions resume, finished ones upload.
* **Remux, then upload.** When the window closes the ADTS file is fsynced and
  closed, then remuxed with `ffmpeg -c:a copy` (no re-encode) into a `.m4a` whose
  MP4 sample table carries the exact duration and sample-accurate seeking. The
  result is uploaded with the AWS SDK, verified with `HeadObject` (size and ETag
  must match) and only then is the local `.aac` deleted. Several sessions of the
  same recording are merged into one object (locally, or by downloading and
  re-remuxing the existing object) rather than becoming separate files. Failures
  retry forever with backoff; permanent-looking errors (credentials, bucket)
  retry slowly and are flagged as *blocked*; a stream whose AAC parameters change
  mid-recording is transcoded instead of copied; an object that fails to remux
  three times in a row is uploaded raw as a marked `.aac` fallback so audio is
  never silently lost.
* **Optional video companion.** With `RECORD_VIDEO=true` the same ffmpeg also
  writes the source's video (plus the same audio) to an MPEG-TS file per run,
  and the upload builds a `.mp4` from it next to the `.m4a` — see
  [Video companion](#video-companion-record_video).
* **S3 first, then eFabrica.** With `EFABRICA_URL`/`EFABRICA_TOKEN` set, the
  stored file is also POSTed to eFabrica as the last step of the upload attempt.
  The audio in S3 always wins: an eFabrica problem is retried on its own
  schedule (the local capture stays on disk meanwhile) and never blocks or
  changes the bucket object — see [eFabrica upload](#efabrica-upload).

State machine per session:

```
recording ─▶ finalized ─▶ uploading ─▶ uploaded          (local file deleted, .m4a in the bucket)
    │            │                          
    │            └────────────────────────▶ kept          (UPLOAD_DISABLED=true: remuxed to <session>.m4a locally,
    │                                                       + <session>.mp4 with RECORD_VIDEO=true)
    │                                       failed        (empty file / file missing / no ADTS frames)
    └── shutdown: stays "recording" with suspendedAt, resumed on next start
```

## Quick start (docker compose)

`docker-compose.example.yml` is a self-contained test setup: the recorder, a tiny
schedule server that serves a schedule whose times are relative to *now*, and an
ffmpeg container generating a live HLS test tone. Uploads are disabled so no R2
account is needed; recordings stay in the `recordings` volume.

```bash
cp .env.example .env                 # UPLOAD_DISABLED=true is active in the example
docker compose -f docker-compose.example.yml up --build

curl -s localhost:8080/api/state | jq .recordings
curl -s localhost:8080/metrics | grep recorder_recordings_active
curl -s localhost:8081/schedule.json       # what the recorder sees
```

Add Prometheus + Grafana (provisioned datasource, dashboard and alert rules from
`example/`):

```bash
docker compose -f docker-compose.example.yml --profile monitoring up --build
# Prometheus http://localhost:9090   Grafana http://localhost:3000 (admin/admin)
```

To record real streams, edit `example/schedule-server/extra-items.json` (two public
SomaFM streams are included but `"disabled": true`) or point `SCHEDULE_URL` at your
own document. To upload to R2 set the `S3_*` variables in `.env` and remove
`UPLOAD_DISABLED`.

## Schedule document

`GET SCHEDULE_URL` must return JSON — either an array of items or an object with
an `items` array (`streams` / `recordings` are accepted aliases). Unknown fields
are ignored.

```json
[
  {
    "id": "radio1-morning",
    "name": "Radio 1 – Morning Show",
    "type": "hls",
    "source": "https://cdn.example.com/radio1/live.m3u8",
    "start": "2026-08-30T06:00:00+02:00",
    "end":   "2026-08-30T09:00:00+02:00"
  },
  {
    "id": "radio2-evening",
    "type": "icecast",
    "source": "https://ice.example.com/radio2.mp3",
    "start": 1756576800,
    "end":   1756587600,
    "key": "radio2/2026-08-30/evening",
    "codec": "aac",
    "bitrate": "96k",
    "headers": { "Authorization": "Bearer …" },
    "startEarly": "15s",
    "stopLate": "60s",
    "streamInfo": { "matchId": 4711, "commentator": "Jan Novák", "language": "cs" }
  }
]
```

| Field | Required | Meaning |
|---|---|---|
| `id` | yes | Stable, unique identifier. Used for the local directory, default object key and metric labels. Any string (or number); unsafe characters are replaced and a hash suffix added for file names. |
| `name` / `title` | no | Human readable, stored in object metadata. |
| `source` / `url` | yes | `http(s)` URL of an HLS playlist or an Icecast/HTTP stream. Prefer *media* playlists over master playlists (with `RECORD_VIDEO=true` a master's highest-bandwidth variant is recorded; see [Video companion](#video-companion-record_video)). |
| `type` | no | `hls`, `icecast` or `auto` (default). Only used to pick HLS-specific ffmpeg options; `.m3u8` URLs are detected automatically. |
| `start`, `end` | yes | RFC 3339 (`2026-08-30T06:00:00+02:00`, fractional seconds allowed) or unix seconds (number or numeric string; > 1e11 is treated as milliseconds). Timestamps **without an offset** are interpreted in `SCHEDULE_DEFAULT_TZ` (default UTC). `end` must be after `start`. Aliases: `startTime`, `start_time`, `from`; `endTime`, `end_time`, `to`. |
| `key` / `objectKey` | no | Explicit object name for this recording's `.m4a` in the bucket (`S3_PREFIX` is still prepended, `.m4a` appended unless already present). Without it the default `{date}/{safeId}.m4a` key is used (see below). |
| `codec` | no | `auto` (default, probe and copy AAC sources), `copy`, or `aac` (always transcode). |
| `bitrate` | no | Transcode bitrate (`"128k"` or a number in bit/s). Default `AUDIO_BITRATE`. |
| `headers` | no | Extra HTTP headers sent by ffmpeg (auth tokens, referer …). Never exposed by the API. |
| `startEarly`, `stopLate` | no | Per-item override of `RECORD_START_EARLY` / `RECORD_STOP_LATE` (`"15s"` or seconds). |
| `stallTimeout` | no | Per-item override of `FFMPEG_STALL_TIMEOUT` (≥ 5 s). |
| `minProgressRatio` | no | Per-item override of `FFMPEG_MIN_PROGRESS_RATIO` (0–1, `0` turns the slow-stream watchdog off for this item). |
| `insecureTLS` | no | Skip TLS verification for this source (only relevant with `FFMPEG_TLS_VERIFY=true`). |
| `streamInfo` / `stream_info` | no | Any JSON value (normally an object) describing the stream — e.g. match, commentator, language, competition. **Not validated**; copied 1:1 into the recording's [metadata document](#metadata-document-json) as `streamInfo`. Changes are picked up while recording (latest value wins). `null` = absent. Visible in `/api/schedule` and the session sidecar, so do not put secrets in it. |

Validation happens per item: an invalid entry is skipped and reported in
`/api/state` (`schedule.invalidItems`) and `recorder_schedule_invalid_items`,
while the valid ones are applied. A document in which **every** item is invalid is
treated as a failed fetch (a schema change upstream must not stop all recordings).
Duplicate `id`s: the first wins. Duplicate explicit `key`s: the second is invalid.

## Recording rules

* **Start**: an item starts recording when `now ≥ start − startEarly` and
  `now < end + stopLate`, unless a session that *ended normally* already covers
  this window (protects against duplicate sessions after a clock step-back).
* **Stop**: an active recording stops only when
  1. the **latest known** `end + stopLate` has passed — end changes made while
     recording are applied immediately (later end → keeps recording, earlier end → stops); or
  2. the item is **absent** from a *successfully fetched* schedule **before its
     `end`**. An item that disappears after its `end` still records until
     `end + stopLate` (and is not rotated meanwhile), so the scheduler may drop
     ended items right away.
* A changed `start` never affects a running recording. A changed `source` is
  applied at the next ffmpeg restart. An item that becomes *invalid* in a later
  fetch (typo) is **not** treated as removed — the recording continues with its last
  valid definition and `scheduleNote` explains why.
* **Failed fetch** (network error, HTTP error, invalid JSON, all items invalid):
  logged and counted; the last known schedule stays in force. On startup the last
  good schedule is also loaded from `DATA_DIR/schedule.cache.json`.
* **Extension after the end**: if `end` is moved later after the session already
  finished, a new session (a second part of the same recording) captures the
  extension and is merged into the same `.m4a` object. A removed and re-added
  item records again and merges the same way. A new session started while an
  earlier session of the same recording id and key is still uploading inherits
  that session's key ("key pinning") instead of recomputing one, so extensions,
  re-added items and midnight rollovers all land in the same object.
* **Restart / crash**: unfinished sessions found in `DATA_DIR` are resumed from
  their sidecar (no schedule needed), appending to the same file after trimming a
  possibly partial trailing ADTS frame. Finished sessions are queued for upload.
* **Graceful shutdown** (SIGTERM): all ffmpeg processes are stopped concurrently
  (SIGINT ×2, then SIGKILL after `FFMPEG_STOP_GRACE`), sessions are left in state
  `recording` with `suspendedAt` and resume on the next start; in-flight uploads
  get the rest of `SHUTDOWN_TIMEOUT`.
* **ffmpeg failures**: exits, stalls (no data for `FFMPEG_STALL_TIMEOUT`), slow runs
  (less than `FFMPEG_MIN_PROGRESS_RATIO` × `FFMPEG_PROGRESS_WINDOW` of audio produced
  over the last `FFMPEG_PROGRESS_WINDOW` — a source that trickles a frame now and then
  never trips the stall check, but loses the recording just the same) and network
  errors restart ffmpeg with exponential backoff (`FFMPEG_RESTART_BACKOFF_MIN..MAX`)
  for as long as the window is open. The output keeps appending to the same file.
  If ffmpeg rejects one of the optional tuning options (older build, unusual
  source) the session automatically falls back to a minimal command line.
* **Optional rotation**: `MAX_SESSION_DURATION=6h` splits very long windows into
  parts. The upload of a finished part is deferred while a sibling session of the
  same recording is still recording, so rotation merges all parts into the one
  object, in order, once the whole recording has finished — rotation no longer
  bounds how much has to fit on local disk at once ahead of the merge.
* **Disk protection**: below `MIN_FREE_DISK` no new recordings start
  (`recorder_disk_low=1`, `/readyz` → 503); running ones continue. A write error
  (disk full) pauses the affected recording and retries every minute. Low disk
  also blocks the remux/upload drain path (a remux needs working space for the
  output file, and a merge needs room for the downloaded remote object too), so
  a sustained `DiskLow` grows the upload backlog, not just stops new starts.

## Output files and object keys

* Local: `DATA_DIR/recordings/<safeId>/<safeId>_<sessionStartUTC>.aac` + `.json`
  (raw ADTS while recording; unchanged from 1.0.x — this is still the crash-safe
  append target), plus `<session>.vNNNN.ts` video capture files with
  `RECORD_VIDEO=true` (see [Video companion](#video-companion-record_video)).
  `SafeID` turns an arbitrary `id` into a filesystem/object-safe
  name: strings using only `[A-Za-z0-9._-]` up to 64 chars pass through unchanged
  (`match-ro-jpOkle8Mp0` stays as is); anything else is truncated to 48 chars and
  gets an `-<8 hex>` suffix so distinct raw ids never collide.
* Bucket: **one object per recording**, named `{S3_PREFIX}{YYYY-MM-DD of the
  scheduled start in KEY_DATE_TZ}/{safeId}.m4a` — e.g.
  `2026-09-22/match-ro-jpOkle8Mp0.m4a`. There is no folder, no `index.m3u8` and
  no per-session file: every session of the same recording id that shares that
  key is merged into this single object.
* **Explicit `key`** names the object directly:
  `{S3_PREFIX}{strings.Trim(key, "/")}` + `.m4a` (the suffix is not duplicated
  if `key` already ends in `.m4a`, case-insensitively).
* **Key pinning.** When a session starts, if a known session with the same
  recording id already exists whose scheduled end + 1 h is still after the new
  session's start (an extension after the end, a removed-and-re-added item, a
  start that crosses midnight, or a `MAX_SESSION_DURATION` rotation), the new
  session inherits that session's key verbatim instead of recomputing one from
  today's date — otherwise every part of one continuous recording would land in
  a different day's object. The key of a recording, once assigned, only ever
  changes if the object turns out to be foreign (see below).
* **Merging.** Sessions that share the same object key *and* the same recording
  id are a *group*; the group's sessions are uploaded together as one attempt:
    * If they are **all still on local disk**, they are combined and remuxed in
      one pass (the upload of an earlier-finished session is deferred 30 s at a
      time while a sibling of the same key is still recording, so rotation
      merges once, in order, at the very end).
    * If the object **already exists** in the bucket (an earlier session of this
      recording already uploaded), the group merges with it: the existing object
      is downloaded, its AAC is extracted, the new sessions' ADTS is appended,
      the whole thing is remuxed again, and the object is replaced with a
      conditional write (`If-Match` on the ETag just read) so a concurrent
      writer can never be silently overwritten — a changed ETag simply restarts
      the merge from a fresh `HEAD`.
    * Merging is only attempted when the bucket has been proven — at startup,
      once the bucket check succeeds — to enforce conditional writes (see
      `ConditionalWrites` under Deployment
      notes); otherwise, or if the object turns out not to be this recording's
      (no `recording-id` metadata, a different `recording-id`, an inconsistent
      manifest, an out-of-order part, or more than 20 parts already merged), the
      new sessions are **never appended blindly** — they get a `-2`, `-3` … key
      suffix instead (capped at `-4`, then a permanent error) and
      `recorder_object_key_renames_total{reason}` fires so the split is visible.
    * A manifest that names more sessions than the object's declared part count
      is treated as inconsistent and blocks that key entirely (fail closed,
      logged as an error) rather than risk corrupting a merge.
* **Remux, not concatenation.** The object is built with
  `ffmpeg -c:a copy -movflags +faststart -f ipod` (stream copy, no re-encode):
  raw ADTS has no duration/index, so bare byte concatenation plus an estimated
  duration is exactly the bug this format change fixes (see the intro). A
  stream copy is only correct when every part shares the same AAC parameters
  (profile, sample rate, channel config, raw-data-blocks); if a recording's
  parameters changed mid-way (source swap, codec fallback) the affected chunks
  are re-encoded once through ffmpeg's `concat` filter instead, and the object's
  metadata gets `transcoded=true`. HE-AAC (implicit SBR) keeps its ADTS base
  sample rate in the `.m4a` and is treated as uniform.
* **Remux fallback.** After three consecutive remux failures for a key, the
  affected sessions are uploaded as raw ADTS instead, so audio is never
  permanently stuck out of the bucket: key `…-without-the-.m4a-suffix.aac`,
  content type `audio/aac`, metadata `remux-failed=true`. This never merges with
  an existing `.m4a` object (a foreign-looking mix of formats under one key is
  avoided by renaming the group first); it is meant to be remuxed by hand.
* **MP4 metadata** (`ffmpeg -metadata …`, second precision, UTF-8, iTunes
  `ilst` for title/date/comment): `creation_time` = the first run's wall-clock
  anchor (falls back to the first session's scheduled start; omitted if still
  zero), `title` = the recording's name (or id), `date` = the scheduled start
  date (`YYYY-MM-DD`, `KEY_DATE_TZ`), `comment` = recorder version, id, scheduled
  window and redacted source. `description` is a single-line JSON array, one
  entry per ffmpeg run across every merged part, in file order — the
  machine-readable position → wall-clock map that replaces the playlist's
  `#EXT-X-PROGRAM-DATE-TIME`:
  ```json
  [{"sid":"<sessionId>","t":"<anchor RFC3339 ms UTC>","src":"hls-pdt","off":0.000,"dur":3600.240}, …]
  ```
  `off`/`dur` are the run's position and duration (seconds) inside the merged
  file; restart overlaps and gaps are **not** trimmed, so consumers map wall
  time through this table rather than assuming a constant rate. When merging
  with a remote object its table is kept verbatim in front. Capped at 500
  entries (older runs coalesced one-per-session).
* **Consuming the clock.** `ffprobe -show_format file.m4a` prints
  `TAG:creation_time=…`, `TAG:title=…` and `TAG:description=[…]`; any MP4-aware
  player gets correct duration and seeking natively from the sample table — no
  in-band metadata parsing is needed any more.
* **Accuracy** (target "a few seconds"). When the source playlist has
  `#EXT-X-PROGRAM-DATE-TIME` and `CLOCK_PDT_LOOKUP` is on, a run is anchored to the PDT of
  the segment ffmpeg will start with (`hls-pdt`); the residual error is at most one segment
  (the race between the recorder's playlist read and ffmpeg's own, ~5 s). Without a PDT (or
  with the lookup off) the anchor is the recorder's receipt time (`wallclock`), late by the
  live latency (~3 segments on a fresh start). Because a restart re-captures ~one segment
  (fact: a gap is worse than a small overlap), a later run's anchor can step
  slightly back from the previous run's end — reflected verbatim in the `description` table.
* Uploads that are not merging use `If-None-Match: *` so an existing foreign
  object is never overwritten silently; merges use `If-Match` on the object's
  current ETag instead. After every write the object is `HeadObject`-verified
  (size and ETag).
* Object metadata (`x-amz-meta-*`) on the `.m4a`: merge-critical keys
  `recording-id`, `sessions` (comma list of an 8-hex-char digest per merged
  session, in order), `parts` (count) and `last-session-start` are sanitised
  first with a larger cap and never dropped, because merging depends on them.
  Also `name` (RFC 2047 encoded when non-ASCII), `source` (credentials
  redacted), `scheduled-start`/`scheduled-end` (earliest/latest),
  `session-start`/`session-end` (earliest/latest), `duration-seconds` (probed
  duration of the *whole* object — the API's per-session `durationSeconds`
  stays per session), `frames`, `codec`, `profile` (`LC`/`HE-AAC`/… of the first
  chunk), `sample-rate`, `channels`, `ffmpeg-restarts`, `ffmpeg-exit-reasons`,
  `finish-reason`, `recorder-version`, `ffmpeg-runs`, `first-sample-time`,
  `clock-source`, and — only when true — `transcoded`, `stream-params-changed`,
  `remux-failed`. When merging with a remote object, `recording-id`, `name`,
  `scheduled-start`, `session-start`, `first-sample-time`, `clock-source`,
  `sessions` and `parts` are taken from the remote as the base and extended.
  `ffmpeg-exit-reasons` is a compact, sorted `reason=count` summary (e.g.
  `demux-error=3,stream-ended=1`), omitted when there were no exits, summarising
  only the last 20 exits kept in `exits[]` (the unbounded per-reason totals live
  in the `recorder_ffmpeg_exits_total{reason}` metric). Content type
  `audio/mp4`.
* **Metadata document** — see [below](#metadata-document-json): a `.json` under
  the same key carries all of the above in one typed document.
* Notes for consumers: live HLS is delivered a few segments behind real time —
  the first run starts ~3 segments back (natural pre-roll, why
  `RECORD_STOP_LATE` defaults to 30 s), and restarts start at the live edge, so
  a restart may leave a small gap or, for Icecast burst-on-connect, a few
  seconds of overlap — visible in the `description` table's `off`/`dur` pairs,
  not trimmed.

### Metadata document (`.json`)

Every upload of a recording also stores a JSON document next to it, under the
same key with the suffix swapped — `2026-09-22/match-ro-jpOkle8Mp0.m4a` →
`2026-09-22/match-ro-jpOkle8Mp0.json` (content type `application/json`,
object metadata `recording-id`). It holds the same facts as the `.m4a`'s
`x-amz-meta-*` and its MP4 tags, typed and in one place, so a consumer needs
neither a `HEAD` nor an MP4 parser:

```json
{
  "schema": 1,
  "recorderVersion": "1.5.0",
  "recordingId": "match-ro-jpOkle8Mp0",
  "name": "Rádio Jedna",
  "source": "https://example.com/live/master.m3u8",
  "streamInfo": {"matchId": 4711, "commentator": "Jan Novák", "language": "cs"},
  "date": "2026-09-22",
  "scheduledStart": "2026-09-22T18:00:00Z",
  "scheduledEnd": "2026-09-22T20:00:00Z",
  "sessionStart": "2026-09-22T17:59:30Z",
  "sessionEnd": "2026-09-22T20:00:30Z",
  "lastSessionStart": "2026-09-22T17:59:30Z",
  "firstSampleTime": "2026-09-22T17:59:22.120Z",
  "clockSource": "hls-pdt",
  "finishReason": "ended",
  "parts": 1,
  "sessions": ["3f9c0a1b"],
  "ffmpegRuns": 2,
  "ffmpegRestarts": 1,
  "ffmpegExitReasons": {"demux-error": 1},
  "audio": {"key": "2026-09-22/match-ro-jpOkle8Mp0.m4a", "contentType": "audio/mp4",
            "durationSeconds": 7260.416, "frames": 340332, "codec": "aac", "profile": "LC",
            "sampleRate": 48000, "channels": 2},
  "video": {"key": "2026-09-22/match-ro-jpOkle8Mp0.mp4", "stored": true, "kind": "copy",
            "synthetic": false, "codec": "h264", "width": 1280, "height": 720},
  "tags": {"title": "Rádio Jedna", "date": "2026-09-22",
           "comment": "spectado-stream-recorder 1.5.0; id=…", "creationTime": "2026-09-22T17:59:22Z"},
  "runs": [{"sid": "…", "t": "2026-09-22T17:59:22.120Z", "src": "hls-pdt", "off": 0, "dur": 3600.24}, …],
  "updatedAt": "2026-09-22T20:02:11.503Z"
}
```

* Field meanings are those of the object metadata above (`camelCase` instead of
  `kebab-case`); times are RFC 3339 UTC, `firstSampleTime`/`runs[].t`/`updatedAt`
  with milliseconds. `runs` is exactly the `description` table embedded in the
  `.m4a`. `name` is always the real (decoded) name. Empty values are omitted.
* `audio.transcoded` / `audio.remuxFailed` appear only when true. For the raw
  `.aac` remux fallback the document has the same base name, `audio.key` points
  at the `.aac`, there are no `tags` (raw ADTS has no container), and `runs` is
  still filled.
* `streamInfo` is the schedule item's `streamInfo`, copied verbatim (no schema
  check; the recorder does not interpret it). With several sessions it is the
  value of the newest session that had one; absent when the item has none. It
  is not put into `x-amz-meta-*` nor into the MP4 tags (size budget).
* `video` is present only with `RECORD_VIDEO=true`: `stored: false` plus
  `error` when the recording was uploaded without its `.mp4`.
* `schema` is bumped on an incompatible change; new fields may be added
  without a bump.
* **When it is written.** Right before the `.m4a` (after the `.mp4`), and
  rewritten by every merge, so it always describes the latest object. It is
  derived data and written unconditionally (no `If-Match`). A transfer error
  retries the whole upload attempt like an error on the audio; a permanent
  refusal (e.g. access denied) is logged and costs the document only — the
  audio is still stored (`recorder_metadata_uploads_total{result="failure"}`).
  Recordings uploaded before this feature have no document; kept mode
  (`UPLOAD_DISABLED=true`) writes none.

### eFabrica upload

Off unless `EFABRICA_URL` **and** `EFABRICA_TOKEN` are set (one without the
other is a startup error; both are ignored with a warning in kept mode,
`UPLOAD_DISABLED=true`). Every stored recording is then also sent to the
eFabrica document API as one `multipart/form-data` `POST` to
`EFABRICA_URL?api_token=<token>`. `EFABRICA_URL` is the full endpoint (e.g.
`https://audio.livesport.digital/api/v1/documents/`) and must not contain
`api_token` itself.

| Form field | Value |
|---|---|
| `file` | The stored audio file (`audio/mp4` for `.m4a`, `audio/aac` for the raw `.aac` fallback), file name = last path element of the object key (`match-x.m4a`, `match-x-2.m4a`, `match-x.aac`) |
| `title` | `{YYYY-MM-DD} {language} {home} x {away}` — see below |
| `description` | `Label: value` lines — see below |
| `source_name` | Same as the file name |
| `source_url`, `start_at`, `end_at`, `account_id` | Sent, always empty |

**Title.** The non-empty parts of: the schedule start date in `KEY_DATE_TZ`
(same date as the key's folder; falls back to the session start, then now), the
`streamInfo` `language`, and the teams — `homeParticipantName x
awayParticipantName` when both exist, else `participantNames`, else the item
`name`, else the recording id. Cut to 255 characters. Examples:
`2026-09-02 cs Sparta Praha x Slavia Praha`; without `language`
`2026-09-02 Sparta Praha x Slavia Praha`; without `streamInfo`
`2026-09-02 Test a`. `streamInfo` is read leniently (a missing field, another
type or a non-object is just skipped) and **only here**; the `.json` metadata
document still carries it verbatim.

**Description.** One `Label: value` line per known fact, in this order, lines
without a value omitted, cut to 8000 characters: `Match`, `Sport`,
`Competition`, `Language`, `Commentator`, `Stream type` (with ` (relay of …)`),
`Match start`, `Match end`, `Match ID`, `Match hash`, `Stream ID`, `Recording`
(item name), `Recording ID`, `Scheduled`, `Recorded` (RFC 3339 in
`KEY_DATE_TZ`), `Duration` (when known), `Parts` (when merged), `File` (object
key), then every other scalar top-level `streamInfo` key, sorted, as
`key: value`. The source URL is never included. Example:

```
Match: Sparta Praha x Slavia Praha
Sport: Football
Competition: Chance Liga
Language: cs
Commentator: Jan Novák
Stream type: commentator
Match start: 2026-09-02T18:45:00Z
Match ID: 123456
Match hash: AbCd1234
Stream ID: s-42
Recording: Sparta Praha - Slavia Praha (cs)
Recording ID: match-123456-cs
Scheduled: 2026-09-02T20:30:00+02:00 – 2026-09-02T22:45:00+02:00
Recorded: 2026-09-02T20:25:03+02:00 – 2026-09-02T22:50:00+02:00
Duration: 2h24m57s
File: recordings/2026-09-02/match-123456-cs.m4a
```

**Delivery policy** (see [ADR-0005](docs/adr/0005-efabrica-document-upload.md)):

* **S3 first.** eFabrica is contacted only after the audio object is stored and
  verified. The step runs inside the upload attempt (the main `.m4a` path and
  the raw `.aac` fallback) and sends the file that attempt built.
* **At-least-once per stored object version**, exactly once in normal
  operation. The outcome is recorded on the session sidecar and `/api`
  (`efabricaUploadedAt`, `efabricaAttempts`, `efabricaError`,
  `efabricaAbandoned`).
* **Merges.** Every newly stored version is posted. If a later session is
  merged into an object that was already delivered, eFabrica gets a second,
  complete document with the same title and `source_name`; the API is
  POST-only, so the older, shorter one stays. Renamed keys (`-2`) and the
  `.aac` fallback are separate objects, hence separate documents.
* **Retry.** A failed POST keeps the recording `finalized` with the local
  capture on disk; `lastError` starts with `efabrica: `. The retry downloads
  the stored object again and posts it (audio is not re-uploaded). Schedule:
  1 min, doubling up to 1 h, at most 30 attempts (about 24 h). This is
  separate from the S3 backoff: it does not count in
  `uploads_total{result="failure"}` or `upload_oldest_pending_age_seconds`;
  see `recorder_efabrica_pending`. On the raw fallback a retry moves the
  sessions to the stored `.aac` key instead of remuxing again.
* **Abandon.** A permanent refusal (HTTP 400, 413, 414, 415, 422), a missing or
  empty file, a low disk, or the 30th failed attempt gives up the step: the
  capture is then deleted, `efabricaError` stays in the sidecar and `/api`,
  `recorder_efabrica_uploads_total{result="abandoned"}` is counted, an Error is
  logged and the `EFabricaUploadsAbandoned` alert fires. The audio is complete
  in S3 and can be sent by hand. A recording waiting for its next retry checks
  for a low disk every 5 s, so the capture is freed within seconds of
  `MIN_FREE_DISK` being crossed, not when the backoff runs out. Every other failure — including 401, 403, 404,
  405 and redirects (never followed) — is retried, so a wrong token or URL can
  be fixed inside the window.
* **No backfill.** Recordings uploaded before the feature was enabled are not
  sent.
* **Accepted duplicate windows.** A crash between the server's 2xx and the
  sidecar write, or a timeout after the server accepted the file, may produce a
  duplicate document on retry.
* **Secrets.** The token is scrubbed from every error, log line, sidecar and
  `/api` field; it is never in metrics or the startup banner. Success is a 2xx
  status only (the response body is not interpreted; a 512-byte excerpt of an
  error body is logged).

### Video companion (`RECORD_VIDEO`)

Off by default; with it off nothing on this page changes. With
`RECORD_VIDEO=true` every recording gets, **in addition to** its unchanged
`.m4a`, a `.mp4` (H.264 + the same AAC) under the same key with the suffix
swapped — `2026-09-22/match-ro-jpOkle8Mp0.m4a` → `2026-09-22/match-ro-jpOkle8Mp0.mp4`,
content type `video/mp4`. Design and trade-offs: [ADR-0002](docs/adr/0002-optional-video-companion.md).

* **Pinned per session.** A session's mode (`video` in the API/sidecar) is set
  when the session is created; flipping the variable only affects new
  sessions. Sessions recorded without it (or before an upgrade) contribute a
  black picture when merged into a recording that has video.
* **Which video.** The source is probed once per session (the same ffprobe that
  decides the audio codec). No video stream → black picture at upload
  (`videoSource=none`). H.264/HEVC → stream-copied (`copy`, no re-encode);
  any other codec → re-encoded live to H.264 (`x264`, libx264 `veryfast` CRF 23).
  An HLS **master** playlist with several video variants → the variant with the
  highest `BANDWIDTH`, together with that variant's own audio (when it has one
  of the same codec and AAC profile as the first audio, and not xHE-AAC;
  `videoAudioMap` — if the video output still fails with it, the next run
  retries with the first audio before video is given up). The `.m4a` keeps the first audio stream
  exactly as without video, so when the highest variant is not listed first
  ffmpeg downloads **two** variants (the first for the `.m4a`'s audio, the
  highest for the picture): ingress is the sum of both. Prefer a media
  playlist, or a master that lists its highest variant first.
* **Capture.** The same ffmpeg process gets a second output: the chosen video
  plus its audio (encoded like the ADTS output), written to
  `DATA_DIR/recordings/<safeId>/<session>.v0001.ts`, `.v0002.ts` … (one MPEG-TS
  file per ffmpeg run, listed in `runs[].videoFiles`). The ADTS output is
  byte-identical to an audio-only run and stall detection still watches it
  only. Video problems never stop the audio — video capture is turned off for
  the rest of the session (`videoSource=none`, `videoCaptureError`,
  `recorder_video_capture_disabled_total{reason}`) when:
  * two consecutive runs end with an error of the video output itself
    (encoder, muxer, map or TS write; ffmpeg's `vost#1`/`out#1`/`libx264`
    lines) — even when they wrote some audio first, since ffmpeg opens the
    video encoder only on the first frame (`reason="output-error"`); or
  * runs produce no audio at all with the video output active and no line of
    its own: after two, one trial run goes without video; if it produces audio,
    the next run tries video again and only if that one is empty too is video
    turned off (`reason="empty-runs"`). A source outage that ends during the
    trial therefore does not cost the picture (the trial run itself stays
    audio-only until it ends).

  A stream-copy rejection of the audio is handled exactly as without video
  (two rejected runs → transcode; only the current run's ffmpeg output is
  read, so an earlier video run's errors never count), and a source change
  starts the counting over (and clears `videoCaptureError`).
* **Building the `.mp4`** (at upload, after the `.m4a` is built, before it is
  put): the recording is split into segments in timeline order — the remote
  part when merging, then every run of every new session; a run with TS files
  is a *video* segment, a run without (or a session without `video`) is an
  *audio* segment. Then:
  * only audio segments → **black**: a 16x16, 1 fps H.264 picture
    (libx264 `ultrafast`, `stillimage`) over the merged `.m4a`'s audio,
    stream-copied; metadata `synthetic-video=true`;
  * only video segments with identical parameters (video codec, profile,
    size, pixel format; audio codec, sample rate, channels) → **copy**: the
    TS files are joined with ffmpeg's concat demuxer and stream-copied (no
    re-encode);
  * anything mixed (resolution or codec change, audio-only runs between video
    runs) → **transcode**: one libx264 `veryfast` CRF 23 pass, scaled/padded to
    the first video segment's size and frame rate, audio-only stretches get a
    black picture, AAC at the session bitrate.

  Every result is verified with ffprobe (streams, codecs, packet counts,
  duration) before it is uploaded. A TS file that declares a video stream but
  carries no video packet (a run killed before its first frame) counts as an
  audio segment. The concat list gives every file but the last an explicit
  duration (the end of its longest stream), because a killed run's audio
  usually runs on past its last video frame; each join therefore adds up to
  ~0.1–0.4 s (the shorter stream's tail), so a multi-run `.mp4` can be
  marginally longer than its `.m4a` — use the `.m4a`'s `description` table
  for wall-clock mapping. Stream-copied HEVC is tagged `hvc1` (Apple players
  refuse `hev1`).
* **Merging.** When the `.m4a` merges with an existing object, an existing
  `.mp4` whose `sessions` manifest equals the remote `.m4a`'s (and is not
  synthetic) is downloaded and its video reused; otherwise the remote part
  becomes an audio segment (black). A `.mp4` whose manifest already equals the
  manifest this attempt is about to store (an earlier attempt stored the
  `.mp4` and then failed on the `.m4a`) is kept as it is, and a real one that
  holds the remote parts plus the first of the new sessions is extended — so
  a failed `.m4a` put never turns a stored picture black. A `.mp4` with a
  missing or foreign `recording-id` renames the group to a `-2` key exactly
  like a foreign `.m4a`. The `.mp4` is written **conditionally** when the
  endpoint enforces conditional writes (`If-None-Match: *` for a new `.mp4`,
  `If-Match` on the one the attempt read), so another recorder's `.mp4` under
  the same key is never replaced — the attempt restarts and moves to a `-2`
  key instead. Only on an endpoint that does not enforce them is it written
  unconditionally. Known limit: after a video give-up the stored `.mp4` lags
  the `.m4a`, and the next merge rebuilds it with the stored part black.
* **Audio always wins.** An `.mp4` build that fails is retried with the whole
  upload attempt; after 3 consecutive failures for a key the `.m4a` is
  uploaded without the `.mp4` (`videoError`, `recorder_video_builds_total{result="failure"}`).
  When the disk preflight fits the audio but not the video
  (`recorder_video_builds_total{kind="none",result="nospace"}`) the attempt
  is retried like any disk shortage; only after the shortage has lasted
  30 minutes without a break is the `.m4a` uploaded without the `.mp4`. An
  endpoint that refuses the `.mp4` put for good (a permanent error) costs the
  `.mp4` only. On a give-up, sessions that a `.mp4` stored by an earlier
  attempt already holds stay `videoUploaded`. The raw-`.aac` remux fallback never has a `.mp4`. Transient
  network/put errors on the `.mp4` retry like any upload error. An attempt
  that finds every session already in the `.m4a` (a crash after the puts)
  still checks the `.mp4` and sets `videoUploaded`/`videoError`.
* **Object metadata** on the `.mp4`: the `.m4a`'s manifest keys
  (`recording-id`, `sessions`, `parts`, `last-session-start`) and the same
  descriptive fields, plus `media=video`, `video-kind` (`black`|`copy`|`transcode`),
  `synthetic-video`, `video-codec`, `width`, `height`. MP4 tags
  (`creation_time`, `title`, `description` …) are the same as the `.m4a`'s.
* **Kept mode** (`UPLOAD_DISABLED=true`): `<session>.mp4` is built next to
  `<session>.m4a` with the same rules (no remote part) and reported as
  `outputVideoFile`; on failure the TS files stay on disk and the error is
  logged.
* **Cleanup.** TS files are deleted with the session's `.aac` (after a
  verified upload, by retention, or when a run produced no audio); the
  orphan scan also reports stray `.ts`/`.mp4` files.

## Configuration

Everything is configured through environment variables (see `.env.example`).
Durations accept Go syntax (`90s`, `5m`, `1h30m`) or plain seconds; sizes accept
`16MiB`, `2GiB`, `512k`.

**Schedule**

| Variable | Default | Description |
|---|---|---|
| `SCHEDULE_URL` | *required* | URL of the JSON schedule. |
| `SCHEDULE_POLL_INTERVAL` | `60s` | Fetch interval (min 5 s). Until the first schedule is loaded the recorder retries every 5 s. `ETag`/`If-None-Match` is used when the server supports it. |
| `SCHEDULE_FETCH_TIMEOUT` | `20s` | HTTP timeout for one fetch. |
| `SCHEDULE_AUTH_HEADER` | – | Extra header for the fetch, e.g. `Authorization: Bearer …`. |
| `SCHEDULE_DEFAULT_TZ` | `UTC` | Zone for timestamps without an offset (e.g. `Europe/Prague`). |

**Storage / upload**

| Variable | Default | Description |
|---|---|---|
| `DATA_DIR` | `/data` | Recordings, sidecars, schedule cache, lock file. |
| `S3_ENDPOINT` | *required*¹ | `https://<ACCOUNT_ID>.r2.cloudflarestorage.com` |
| `S3_REGION` | `auto` | R2 uses `auto`. |
| `S3_BUCKET`, `S3_ACCESS_KEY_ID`, `S3_SECRET_ACCESS_KEY` | *required*¹ | R2 API token with *Object Read & Write* on the bucket (read is needed to download and merge an existing `.m4a`). |
| `S3_PREFIX` | – | Key prefix (`recordings/`); normalised to end with `/`. |
| `S3_FORCE_PATH_STYLE` | `true` | Path-style URLs (works for every bucket name on R2). |
| `S3_CHECKSUM_ALGORITHM` | `none` | `none`, `crc32` or `crc32c`. Checksums are only sent when required (R2 compatibility); size is always verified with `HeadObject`. |
| `S3_CONDITIONAL_PUT` | `true` | Use `If-None-Match: *` to avoid overwriting objects. Automatically disabled if the endpoint answers `NotImplemented`. |
| `UPLOAD_CONCURRENCY` | `4` | Parallel uploads (each uses up to 3 part uploads). |
| `UPLOAD_PART_SIZE` | `16MiB` | Multipart part size (5 MiB – 5 GiB). |
| `UPLOAD_BACKOFF_MAX` | `5m` | Cap for the retry backoff (blocked uploads retry every 15 min). |
| `UPLOAD_MIN_THROUGHPUT` | `128KiB` | Assumed minimum upload speed (bytes/s); one attempt may take 10 min + size ÷ throughput before it is retried. |
| `UPLOAD_DISABLED` | `false` | Keep recordings locally (state `kept`). ¹ S3 variables are then optional. |

**eFabrica upload** (optional, see [eFabrica upload](#efabrica-upload))

| Variable | Default | Description |
|---|---|---|
| `EFABRICA_URL` | – | Full endpoint of the document API, `http(s)://…` without `api_token` (e.g. `https://audio.livesport.digital/api/v1/documents/`). Must be set together with `EFABRICA_TOKEN`. Unset = feature off; ignored with a warning when `UPLOAD_DISABLED=true`. |
| `EFABRICA_TOKEN` | – | API token, sent as the `api_token` query parameter. Secret: never logged, stored or shown in `/api`. |

**Housekeeping**

| Variable | Default | Description |
|---|---|---|
| `RETENTION_UPLOADED` | `24h` | How long uploaded/failed sidecars stay visible in the API before they are removed. |
| `MIN_FREE_DISK` | `2GiB` | Refuse to start new recordings below this free space. |

**Recording**

| Variable | Default | Description |
|---|---|---|
| `RECORD_START_EARLY` | `10s` | Start this much before `start`. |
| `RECORD_STOP_LATE` | `30s` | Stop this much after `end` (covers live-stream latency). |
| `MAX_SESSION_DURATION` | `0` | Rotate very long sessions into parts (`0` = never, min `1m`). |
| `MAX_RECORDINGS` | `0` | Hard cap on simultaneous recordings (`0` = unlimited). |
| `AUDIO_CODEC` | `auto` | `auto` (copy AAC, transcode the rest), `copy`, `aac`. |
| `AUDIO_BITRATE` | `128k` | Transcode bitrate. |
| `RECORD_VIDEO` | `false` | Also produce a `.mp4` video companion next to every `.m4a` (same key, `.mp4` suffix; the `.m4a` is unchanged). Pinned per session when it is created. Requires an ffmpeg with libx264 — the recorder refuses to start otherwise. See [Video companion](#video-companion-record_video). |
| `FFMPEG_PATH`, `FFPROBE_PATH` | `ffmpeg`, `ffprobe` | Binaries (the image ships a static ffmpeg 8.0 with libx264). |
| `FFPROBE_TIMEOUT` | `15s` | Probe timeout in `auto` mode. |
| `PROBE_CONCURRENCY` | `32` | Max concurrent probes at mass start (recurring shows reuse the previous session's codec decision). |
| `FFMPEG_USER_AGENT` | `spectado-stream-recorder/1.0` | Sent to stream servers. |
| `FFMPEG_RW_TIMEOUT` | `10s` | Network I/O timeout inside ffmpeg. |
| `FFMPEG_STALL_TIMEOUT` | `60s` | Restart ffmpeg when no data arrived for this long (≥ 4× HLS segment duration). |
| `FFMPEG_PROGRESS_WINDOW` | `2m` | Window of the slow-stream watchdog (≥ 30 s). The first window of every ffmpeg run is a grace period. |
| `FFMPEG_MIN_PROGRESS_RATIO` | `0.5` | Restart ffmpeg (exit reason `slow`) when a run produced less audio (media time of complete ADTS frames) than this share of the last `FFMPEG_PROGRESS_WINDOW`. `0` = off. |
| `FFMPEG_RESTART_BACKOFF_MIN` / `_MAX` | `1s` / `30s` | Restart backoff (reset after a run that lasted > 1 min). |
| `FFMPEG_STOP_GRACE` | `5s` | Time between SIGINT and SIGKILL when stopping ffmpeg. |
| `FFMPEG_STDERR_LOG` | `warn` | `warn` (warnings/errors, rate-limited 10/min per stream), `debug`, `off`. The last 20 lines are always kept in the API. |
| `FFMPEG_TLS_VERIFY` | `false` | Verify TLS certificates of `https` sources (ffmpeg's default is off; only the initial request is covered for HLS, ffmpeg does not pass TLS options to segment downloads). |
| `CLOCK_PDT_LOOKUP` | `true` | Read the source playlist's `#EXT-X-PROGRAM-DATE-TIME` to anchor each run's wall clock (fed into the `.m4a`'s `creation_time` and `description` metadata, see "Output files and object keys"); when off (or no PDT) each run is anchored to the recorder's receipt time. Best effort, 3 s timeout, HLS sources only. |
| `KEY_DATE_TZ` | `UTC` | IANA time zone used to compute the date component of the default object key (`{date}/{safeId}.m4a`); validated with `time.LoadLocation` at startup. |

**HTTP / monitoring / lifecycle**

| Variable | Default | Description |
|---|---|---|
| `HTTP_ADDR` | `:8080` | Listen address. |
| `API_TOKEN` | – | Bearer token for `/api/*` (`Authorization: Bearer …` or `?token=`). |
| `METRICS_REQUIRE_AUTH` | `false` | Also protect `/metrics` with `API_TOKEN`. |
| `SYSMON_INTERVAL` | `10s` | System sampling interval. |
| `SHUTDOWN_TIMEOUT` | `45s` | Total budget for graceful shutdown (set the container stop grace period higher). |
| `LOG_LEVEL`, `LOG_FORMAT` | `info`, `json` | Structured logs to stdout (`text` for humans). |
| `GOMEMLIMIT` | `512MiB` (image) | Go heap limit; leaves the container memory to ffmpeg children. |

## HTTP API

| Endpoint | Purpose |
|---|---|
| `GET /healthz` (`/health`, `/heartbeat`) | **Heartbeat / liveness.** `200 {"status":"ok",…}` while the internal reconcile loop is ticking; `503` if it stalled. Use for Docker/Kubernetes liveness. |
| `GET /readyz` | `200` once a schedule is loaded (URL or cache); `503` while none is loaded, during shutdown, or while disk is low. |
| `GET /metrics` | Prometheus / OpenMetrics text format. |
| `GET /api/state` | Everything: version, uptime, health checks, schedule fetch state (last attempt/success/error, item counts, invalid items, clock skew), all sessions with live byte counts, ffmpeg PID/running flag, last stderr lines, upload state and errors, upload queue summary, system snapshot. |
| `GET /api/schedule` | Fetch state + the normalised last known items (header values redacted). |
| `GET /api/recordings` | Sessions only (active first). |
| `GET /api/system` | Host view via `/proc` (CPU %, load, memory, process count), container cgroup view (memory usage/limit, CPU cores used/quota, throttling, pids, OOM kills), disk of `DATA_DIR`, and the recorder process itself (RSS, CPU, goroutines, FDs). |

Secrets never leave the process: URLs are shown with credentials and query values
redacted, header values are replaced by `***`, and the eFabrica token
(`EFABRICA_TOKEN`) is scrubbed from every error text.

Example (abridged):

```json
{
  "ready": true, "healthy": true,
  "schedule": { "loaded": true, "origin": "url", "itemCount": 87, "consecutiveFailures": 0, "lastSuccessAt": "…" },
  "recordings": {
    "active": 42, "ffmpeg": 42, "diskLow": false,
    "uploads": { "pending": 1, "inProgress": 1, "blocked": 0, "uploaded": 130, "failed": 0 },
    "items": [
      { "id": "radio1-morning", "state": "recording", "resolvedCodec": "copy", "bytes": 48213904,
        "ffmpegRunning": true, "pid": 4711, "restarts": 1, "lastDataAt": "…",
        "key": "2026-08-30/radio1-morning.m4a", "outputFile": "", "remuxFailures": 0, "transcoded": false }
    ]
  },
  "system": { "container": { "memoryUsage": 1932735283, "memoryLimit": 4294967296, "cpuUsageCores": 1.4 }, "…": "…" }
}
```

Per-recording diagnostic fields (in each `recordings.items[]` entry):

* `lastError` — the last error string; cleared once the recording uploads
  successfully (kept for upload-error visibility, so it is empty on a healthy
  finished object).
* `recordLastError` — why the *recording* last restarted, built from the
  filtered ffmpeg stderr (preferring the last error-level line). Unlike
  `lastError` it **survives the upload**, so a finished/uploaded item still shows
  why it flapped.
* `exits[]` — a bounded history (last 20) of why each ffmpeg run ended, present
  in every state. Each entry has `at`, `ranSeconds`, `bytes`, `reason` (same set
  as `recorder_ffmpeg_exits_total`), and optionally `exitError`, `stderr`,
  `errorLine`, `suppressed`.
* `stderrSuppressed` — for active recordings, how many benign stderr lines were
  dropped during the current run (see `recorder_ffmpeg_stderr_suppressed_total`).
* `runs[]` — one entry per ffmpeg run that produced audio, present in every state.
  Each has `startedAt`, `endedAt`, `anchor` (wall clock of the run's first sample),
  `anchorSource` (`hls-pdt` or `wallclock`), `offset`/`bytes` (its byte range into
  the local file), `frames` and `durationSeconds`. These feed the `.m4a`'s
  `description` metadata (position → wall-clock map) once uploaded.
* `clockAnchor` / `clockSource` — for active recordings, the wall-clock anchor and
  its source (`hls-pdt` | `wallclock`) of the run currently being captured.
* `outputFile` — local path of the kept `.m4a` once `UPLOAD_DISABLED=true` has
  remuxed it (empty otherwise).
* `remuxFailures` — consecutive remux failures for this recording's object key;
  reaching 3 triggers the raw-`.aac` upload fallback (see "Output files and
  object keys").
* `transcoded` — `true` when the uploaded object was built by re-encoding
  (heterogeneous AAC parameters across parts) rather than a stream copy.
* Video companion (only for sessions created with `RECORD_VIDEO=true`):
  `video` (the session's pinned mode), `videoSource` (`""` not yet probed,
  `copy`, `x264`, or `none` = no video in the source or capture turned off →
  black from then on), `videoCaptureError` (why video capture was turned off for
  this session), `videoUploaded` (the `.mp4` companion holds this session),
  `videoError` (last reason the `.mp4` was skipped — the `.m4a` was still
  uploaded), `outputVideoFile` (kept mode: local path of `<session>.mp4`).
  `runs[].videoFiles` lists the run's MPEG-TS capture files.
* eFabrica (only with `EFABRICA_URL`/`EFABRICA_TOKEN`; `recordings.efabricaEnabled`
  tells whether it is on): `efabricaUploadedAt` (the document was accepted),
  `efabricaAttempts` (failed POSTs so far), `efabricaError` (last reason; the
  token is redacted), `efabricaAbandoned` (given up — the audio is in S3, the
  document was not delivered). While eFabrica is being retried, `lastError`
  starts with `efabrica: `.

## Prometheus metrics

All metrics carry the `recorder_` prefix. Highlights (see `/metrics` for the full,
documented list):

| Metric | Type | Meaning |
|---|---|---|
| `schedule_fetch_total{result}` | counter | `success` / `failure` / `not_modified` |
| `schedule_last_success_timestamp_seconds`, `schedule_consecutive_failures`, `schedule_items`, `schedule_invalid_items`, `schedule_clock_skew_seconds` | gauge | Schedule health |
| `recordings_active`, `ffmpeg_processes` | gauge | Live recordings / ffmpeg children |
| `recordings_started_total`, `recordings_finished_total{reason}`, `recordings_suspended_total`, `recordings_skipped_total{reason}` | counter | Lifecycle (`reason`: ended, removed, rotated, superseded, error / max_recordings, disk_low) |
| `recording_bytes_total{id}`, `recording_ffmpeg_running{id}`, `recording_last_data_timestamp_seconds{id}` | per stream | Throughput and liveness per stream (alert on `time() - last_data > 90`) |
| `ffmpeg_restarts_total{id}`, `ffmpeg_stalls_total`, `ffmpeg_slow_restarts_total`, `ffmpeg_killed_total`, `ffmpeg_spawn_failures_total`, `codec_fallbacks_total`, `write_errors_total` | counter | Stream trouble |
| `ffmpeg_exits_total{reason}` | counter | ffmpeg runs that ended, classified: `write-error`, `disk-full`, `stall`, `slow`, `killed`, `exit-error`, `demux-error`, `stream-ended`. A rising `demux-error` share points at the origin failing playlist reloads. |
| `ffmpeg_stderr_suppressed_total{reason}` | counter | Benign ffmpeg stderr lines dropped before logging (`reason="duplicate_moov"`; see Troubleshooting). |
| `ffmpeg_cpu_seconds_total{id}`, `ffmpeg_memory_rss_bytes{id}` | per stream | Resource use of the ffmpeg children |
| `uploads_total{result}`, `upload_bytes_total`, `upload_duration_seconds` (histogram 1 s – 1 h), `uploads_pending`, `upload_pending_bytes`, `uploads_in_progress`, `uploads_blocked`, `upload_oldest_pending_age_seconds`, `recordings_failed` | | Upload pipeline |
| `remux_total{result}` (`success`\|`failure`\|`nospace`), `remux_duration_seconds` (histogram 0.5 s – 600 s), `remux_transcoded_total` | | ADTS → `.m4a` remux (the copy-vs-transcode decision and how long it takes) |
| `video_builds_total{kind,result}` (`kind`: `black`\|`copy`\|`transcode`, `result`: `success`\|`failure`; plus `kind="none",result="nospace"`: the disk fits the audio but not the companion), `video_capture_disabled_total{reason}` (`output-error`\|`empty-runs`) | counter | `.mp4` video companion (`RECORD_VIDEO=true`): how each companion was built, and sessions whose video capture was turned off (the rest of the session is black in their `.mp4`) |
| `efabrica_uploads_total{result}` (`success`\|`failure`\|`abandoned`) | counter | POSTs to eFabrica: each attempt, and recordings given up (permanent refusal, low disk or 30 failures) |
| `efabrica_pending` | gauge | Recordings stored in S3 and waiting for an eFabrica retry (not part of `uploads_pending`-age alerts) |
| `metadata_uploads_total{result}` (`success`\|`failure`) | counter | Puts of the `.json` metadata document stored next to every recording |
| `upload_merges_total`, `upload_fallback_total`, `object_key_renames_total{reason}` (`conflict`\|`out-of-order`\|`parts-cap`\|`no-conditional-writes`\|`remux-failed`) | counter | One-object-per-recording bookkeeping: how often parts merged into an existing object, fell back to a raw `.aac` upload, or a key had to be renamed because the object under it wasn't safe to merge into |
| `recordings_on_disk_bytes`, `disk_free_bytes{path}`, `disk_used_percent{path}`, `disk_low` | gauge | Local storage |
| `host_cpu_percent`, `host_load1/5/15`, `host_memory_*`, `system_processes` | gauge | Host as seen through `/proc` |
| `cgroup_memory_usage_bytes` (incl. page cache), `cgroup_memory_working_set_bytes` (what OOM acts on), `cgroup_memory_limit_bytes`, `cgroup_cpu_usage_seconds_total`, `cgroup_cpu_usage_cores`, `cgroup_cpu_quota_cores`, `cgroup_cpu_throttled_seconds_total`, `cgroup_pids_current`, `cgroup_oom_kills_total` | | Container (what the limits actually apply to) |
| `self_rss_bytes`, `self_cpu_percent`, `self_open_fds`, `self_threads` + Go/process collectors | | The recorder itself |
| `build_info{version,goversion}`, `ffmpeg_info{version,path}` | gauge | Versions |

Per-`id` series are removed once the last session of an id has been uploaded and
its retention expired, so cardinality stays bounded to recent streams.
Ready-made alert rules and a Grafana dashboard are in `example/alerts.yml` and
`example/grafana/`.

## Deployment notes

**eFabrica egress.** With `EFABRICA_URL` set the recorder needs outbound HTTPS
to the eFabrica host (`audio.livesport.digital:443` for the default endpoint).
Behind a firewall without it, recordings still reach S3 but their captures
stay on disk until the 30 attempts (about 24 h) run out — watch
`recorder_efabrica_pending` and the `EFabricaUploadsRetrying` alert.

**Cloudflare R2.** Create a bucket, then an R2 API token with *Object Read & Write*
limited to that bucket — **read** is now required, not just write, because
merging a recording's later sessions into an existing object downloads it first.
`S3_ENDPOINT=https://<ACCOUNT_ID>.r2.cloudflarestorage.com`,
`S3_REGION=auto`, access key / secret from the token. Add a lifecycle rule
*"Abort incomplete multipart uploads after 1 day"* to the bucket (the recorder also
aborts its own interrupted uploads and cleans stale ones older than 1 h at startup).
At startup, as soon as the bucket check succeeds, the recorder probes whether
the endpoint actually enforces conditional writes (`If-None-Match`/`If-Match` on
both single-part and multipart uploads); merging across sessions is only enabled
when that probe succeeds, and the result is logged once. If the probe itself
cannot run (endpoint unreachable at that moment) it is retried before the first
merge. The shipped ffmpeg build's `ipod`
(MP4/M4A) muxer is what the remux step relies on — a custom `FFMPEG_PATH` must
support `-f ipod` and `-movflags +faststart`.

**Sizing for ~100 streams.**
* CPU: stream copy ≈ 0; transcoding ≈ 1–3 % of a core per stream → 1–3 cores;
  remuxing is a short burst of CPU per finished recording, not sustained load.
* Memory: ~20–50 MB RSS per ffmpeg → plan 2 GiB (copy) to 4 GiB (transcode) for the
  container; Go itself stays well under `GOMEMLIMIT`. The remux step's ffmpeg
  process additionally uses ≈ 14 MB RSS per hour of 48 kHz audio being remuxed
  (one in-memory sample-table entry per frame) — a multi-hour recording's remux
  is measurably heavier than its steady-state capture.
* Threads: ffmpeg keeps several threads even with `-threads 1`; set `pids_limit`
  (or the Kubernetes pod pids limit) to ≥ 8192.
* Disk: 128 kbit/s ≈ 58 MB/h per stream → 100 streams ≈ 5.8 GB/h. Files stay on disk
  until the upload is confirmed, so size the volume for the longest R2 outage you
  want to survive (plus the longest show). Watch `recorder_upload_pending_bytes`.
  A plain remux+upload needs transient headroom of roughly 2× the object size
  (input ADTS + output `.m4a`); a merge needs roughly 4× (also the downloaded
  remote object and its re-extracted ADTS).
* Network: 100 × 128 kbit/s ≈ 13 Mbit/s inbound.
* **`RECORD_VIDEO=true` changes all of the above for video sources.** Disk,
  inbound network, egress and bucket size scale with the source's video
  bitrate: 2–5 Mbit/s ≈ 0.9–2.3 GB/h per stream (×100 ≈ 90–230 GB/h of TS on
  disk, 200–500 Mbit/s inbound), and the audio is stored twice (`.m4a` and
  inside the `.mp4`). `recorder_recording_bytes_total` / the API's `bytes`
  count only the ADTS. A master playlist whose first-listed variant is not the
  highest is downloaded twice over (the audio map follows the first variant,
  the video the highest). Stream copy stays ≈ 0 CPU; a non-h264/hevc source
  (`videoSource=x264`) is re-encoded live (≈ a core per SD stream), and the
  upload adds a `.mp4` build per recording (a remux, or a libx264 transcode
  when parts differ). Upload preflight reserves 1.2× the TS bytes, plus 3× the
  remote `.mp4` when merging. With `UPLOAD_PART_SIZE=16MiB` the multipart limit
  (10 000 parts) caps an object at 160 GB — raise it for very long
  high-bitrate recordings. Audio-only sources cost almost nothing extra (the
  black 16x16 1 fps picture is built at upload in seconds).

**Volume permissions.** The image runs as uid/gid `10001`. A named volume inherits
the right ownership; for a bind mount run `mkdir -p data && sudo chown 10001:10001 data`
(or set `user:` in compose). The recorder exits with an explicit message when
`DATA_DIR` is not writable.

**One instance per data directory.** A lock file (`DATA_DIR/recorder.lock`) prevents
two recorders from appending to the same files.

**Shutdown.** Set the container stop grace period above `SHUTDOWN_TIMEOUT`
(`stop_grace_period: 60s` in compose, `terminationGracePeriodSeconds: 60` in k8s).
Recordings are not uploaded on shutdown — they resume when the container is back
and upload when their window closes.

**Health checks.** The image ships `HEALTHCHECK … recorder healthcheck` (probes
`/healthz` on `HTTP_ADDR`). In Kubernetes use `/healthz` as liveness and `/readyz`
as readiness probe.

**Logs.** JSON to stdout. ffmpeg's own warnings are forwarded rate-limited
(10 lines/min/stream); configure log rotation on the Docker daemon
(`max-size`, see the compose example).

**Security.** Put `API_TOKEN` on `/api/*` when the port is reachable by others
(`/api/state` contains stream URLs — redacted — and file names). `/metrics` can be
protected too (`METRICS_REQUIRE_AUTH=true`). Sources are restricted to
`http`/`https` (ffmpeg protocol whitelist), so a schedule entry can never make the
recorder read local files.

## CI / image tags

`.github/workflows/docker.yml` builds a multi-arch image (linux/amd64, linux/arm64)
on every push and publishes it to GHCR as `ghcr.io/<owner>/<repo>`:

| Branch | Tags |
|---|---|
| `main` | `:main`, `:<version>`, `:<version>-main`, `:sha-<short>` |
| any other branch | `:develop`, `:<version>-develop`, `:sha-<short>` |

`<version>` is read from the `VERSION` file at the repository root (bump it for a
release; it is also baked into the binary: `recorder --version`, `/healthz`,
`recorder_build_info`). `dependabot/**` and `renovate/**` branches are excluded so a
dependency bump cannot overwrite `:develop`. `ci.yml` runs `gofmt`/`go vet`/`go test
-race` and a no-push Docker build on pull requests.

The first push creates a *private* GHCR package — make it public or grant pull
access in the package settings.

## Development

```bash
go build ./... && go test ./... -race          # unit tests (fake ffmpeg, no network)
make e2e                                       # scripts/e2e-local.sh: real ffmpeg, local HLS tone,
                                               # SIGTERM suspend/resume, remux + .m4a validation (~90 s)
make e2e-video                                 # same with RECORD_VIDEO=true (E2E_VIDEO=1): adds an A/V HLS
                                               # stream, validates both .m4a and the .mp4 companions
go run ./cmd/recorder                          # needs SCHEDULE_URL etc. in the environment

# run against a local test stream without Docker (or simply `make e2e`)
mkdir -p /tmp/www/hls
ffmpeg -re -f lavfi -i "sine=frequency=440" -c:a aac -f hls -hls_time 2 -hls_list_size 6 \
       -hls_flags delete_segments /tmp/www/hls/test.m3u8 &
# the example schedule server serves /tmp/www and a schedule whose window is "now"
PORT=8081 WWW_ROOT=/tmp/www STREAM_BASE=http://127.0.0.1:8081 RECORD_MINUTES=10 \
  python3 example/schedule-server/server.py &
SCHEDULE_URL=http://127.0.0.1:8081/schedule.json UPLOAD_DISABLED=true DATA_DIR=/tmp/rec \
  LOG_FORMAT=text go run ./cmd/recorder
```

Layout: `cmd/recorder` (main, subcommands) · `internal/config` (env) ·
`internal/schedule` (fetch/parse/cache) · `internal/recorder` (state machine, ffmpeg
supervisor, sidecars, upload queue, eFabrica step, API views) · `internal/storage` (S3/R2) ·
`internal/efabrica` (eFabrica document API client) ·
`internal/adts` (ADTS parsing, tail trimming, run scanning, homogeneous-chunk
detection) · `internal/remux` (ADTS → `.m4a` via ffmpeg: copy path, transcode
fallback, probe, extract; TS/ADTS → `.mp4` video companion: black, concat,
transcode, probe, extract) · `internal/sysmon` (system/cgroup sampling) ·
`internal/metrics` · `internal/httpapi` · `example/` (compose assets, schedule
server, Prometheus rules, Grafana dashboard).

## Troubleshooting

| Symptom | Where to look |
|---|---|
| Recording never starts | `/api/schedule` → is the item valid (`info.invalidItems`)? Is `now` inside `start−startEarly … end+stopLate`? `recorder_recordings_skipped_total{reason}` (disk low, max recordings). |
| `ffmpegRunning: false`, `restarts` climbing | `lastError` / `lastStderr` in `/api/recordings` (404s, DNS, `matches no streams` = not an audio stream, `not in allowed_segment_extensions` = unusual HLS segment names — handled automatically on ffmpeg ≥ 7.1). Also see `recordLastError` and `exits[].reason` (survive the upload). |
| `restarts` climbing with `exits[].reason = demux-error` | The origin returned 5xx or timed out on a live-playlist reload. ffmpeg retries a failed reload exactly once and then exits 0 (logging a trailing `[error] Error during demuxing`), so the supervisor restarts. `-reconnect*` options do **not** apply to segment/reload requests, so they cannot help here. Fixes: ask the origin to stop returning 5xx on reloads, and raise `hls_list_size` on the origin to a 30–60 s DVR window so a single failed reload is not fatal. |
| `Found duplicated MOOV Atom. Skipped it` in ffmpeg output | Benign. With fMP4/CMAF live HLS the ffmpeg hls demuxer re-fetches and re-pushes `init.mp4` before every segment (~every 5 s) and the mov reader warns about the second moov; timing comes from `moof`/`tfdt`, so nothing is lost for copy or transcode. The recorder filters it out of `lastStderr`/`lastError` and counts it in `recorder_ffmpeg_stderr_suppressed_total{reason="duplicate_moov"}`. No ffmpeg option suppresses it; the only way to remove it at the source is an MPEG-TS segmenter (`-hls_segment_type mpegts`) on the origin. |
| File grows but upload never happens | Uploads happen only after the window closes. Then check `uploads.blocked`, `lastError` (`AccessDenied`, `NoSuchBucket` …), `recorder_upload_oldest_pending_age_seconds`. |
| `lastError` starts with `efabrica: HTTP 401`/`403`/`404` | The eFabrica token or URL is wrong. The audio is already in S3. The step is retried (1 min doubling to 1 h, 30 attempts, about a day), so fixing `EFABRICA_TOKEN`/`EFABRICA_URL` and restarting inside that window delivers it. |
| `efabricaError` with `HTTP 413`/`415`/`422`, `efabricaAbandoned: true` | eFabrica refused the file (too large, wrong type, rejected title/description). Abandoned at once, no retry; the audio is in S3 — send it by hand. |
| `recorder_efabrica_pending` > 0 for long, captures not deleted | eFabrica is unreachable or failing; see `lastError`/`efabricaAttempts`. Disk and `uploads_pending` stay up until it recovers or gives up. |
| `/readyz` 503 | No schedule loaded yet (URL unreachable and no cache), disk below `MIN_FREE_DISK`, or shutting down. |
| Recording stopped unexpectedly | `finishReason`: `ended` (end passed — check `end`/`stopLate`), `removed` (item absent from a successful fetch before its `end`), `rotated` (`MAX_SESSION_DURATION`). |
| `another recorder instance is already using DATA_DIR` | Two containers share the volume — run one per data directory. |
| `remuxFailures` climbing, `recorder_remux_total{result="failure"}` | ffmpeg rejected the input (corrupt tail, unsupported parameters) — check the recording's `lastError` for ffmpeg's last stderr line. After 3 consecutive failures the recording is uploaded raw as a `.aac` fallback (`remux-failed=true` metadata, `recorder_upload_fallback_total`) so it is not lost; remux it by hand once the cause is fixed. |
| `recorder_remux_total{result="nospace"}` rising, uploads not progressing | Not enough free disk for the remux/merge temp files (`MIN_FREE_DISK` protects new recordings, not necessarily a remux mid-backlog) — free space or grow the volume; this is retried without counting as a remux failure. |
| "recording written to a second object" in the logs, `recorder_object_key_renames_total{reason}` | The object under this recording's key was not safe to merge into (`conflict`: foreign or mismatched object; `out-of-order`: an earlier part arrived after a later one was already uploaded; `parts-cap`: 20-part merge limit hit; `no-conditional-writes`: the bucket doesn't enforce `If-Match`/`If-None-Match`; `remux-failed`: the fallback path never merges) — the recording continues under a `-2`/`-3` suffixed key instead of risking data loss; both objects belong to the same recording. |
| `RECORD_VIDEO=true requires an ffmpeg with the libx264 encoder` at startup | `FFMPEG_PATH` points at a build without libx264 (`ffmpeg -h encoder=libx264` must print `Encoder libx264`). Use the image's ffmpeg or a GPL build. |
| A recording has a `.m4a` but no `.mp4` (`videoError` set, `recorder_video_builds_total{result="failure"}`) | Building the companion failed three times for that key — the `.m4a` was uploaded on its own by design (video never costs audio). `videoError` holds ffmpeg's reason. Also expected for the raw-`.aac` remux fallback, which never gets a `.mp4`. |
| `.mp4` of a video source is black, entirely or from some point on | `videoSource=none`. Either the source had no video stream when probed — then the whole `.mp4` is the black 16x16 picture (`synthetic-video=true`, `video-kind=black`) — or video capture was turned off mid-session (`videoCaptureError`; `recorder_video_capture_disabled_total{reason="output-error"}`: the video output itself failed twice, or `{reason="empty-runs"}`: ffmpeg produced nothing with the video output active but audio without it, twice over). In the second case the runs captured before the switch keep their picture: the `.mp4` is a transcode at the first captured size with a black stretch for the rest (`video-kind=transcode`, `synthetic-video=false`); it is entirely black 16x16 only if no run captured any video. A recurring show re-probes next session; a source change re-probes at once. |
| `object manifest inconsistent; refusing to merge` | The object's `sessions`/`parts` metadata doesn't agree with itself (hand-edited object, corrupted metadata) — merging is blocked entirely for that key rather than guessing; the local `.aac` is kept so nothing is lost while you investigate. |
