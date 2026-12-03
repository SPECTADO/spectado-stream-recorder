---
spoor_id: aa6e0942-6cfa-4746-8fca-887bc316208e
---
# ADR-0006: Also post every stored recording to the eFabrica document API

- **Status:** Accepted
- **Date:** 2026-12-01
- **Deciders:** Ladislav Soukup (requirement VAT-1030: every recording must
  also reach eFabrica), Claude (design)
- **Tags:** upload, efabrica
- **Related:** [ADR-0001](0001-m4a-single-object-per-recording.md),
  [ADR-0002](0002-optional-video-companion.md),
  [ADR-0003](0003-json-metadata-document.md),
  [ADR-0004](0004-opaque-stream-info.md)

## Context

Besides the bucket, each finished recording has to be delivered to the
eFabrica document API (`POST` multipart, `api_token` in the query string). The
audio object in S3/R2 stays the primary artifact (ADR-0001), so an eFabrica
problem must never block, change or lose it. The API is POST-only as far as we
know: a posted document cannot be replaced or deleted, and the response format
is undocumented (only the status code is judged).

## Decision

* **S3 first, always.** The POST is one extra step inside the upload attempt,
  after the object is stored and verified and before the sessions are marked
  `uploaded` — for the `.m4a` and for the raw `.aac` fallback. It sends the
  file the attempt just built (no second remux). It is enabled by
  `EFABRICA_URL` + `EFABRICA_TOKEN` (both or neither); with
  `UPLOAD_DISABLED=true` it is ignored with a startup warning.
* **Delivery policy: at-least-once per stored object version**, exactly once in
  normal operation. State lives in four `omitempty` fields on every session
  sidecar of the group (`efabricaETag`, `efabricaUploadedAt`,
  `efabricaAttempts`, `efabricaError`), fsynced right after a 2xx.
* **Merges.** Every newly stored version is posted. A merge after an earlier
  delivery produces a second, complete document with the same title and
  `source_name`; the older, shorter one stays. This is rare: siblings that are
  still recording defer the upload and are merged locally. Renamed keys
  (`-2`) and the `.aac` fallback are separate objects and so separate
  documents.
* **Own retry schedule.** A failed POST keeps the session `finalized` and the
  local capture on disk; the retry goes through the present-only path
  (download the stored object, verify its ETag, post it) without re-uploading
  audio. Backoff 1 min doubling to 1 h, at most 30 attempts (about 24 h). It
  is separate from the S3 backoff and metrics: it does not count in
  `uploads_total{failure}` / `upload_retries_total` or in
  `upload_oldest_pending_age_seconds`; it shows in `recorder_efabrica_pending`.
  A per-key in-memory gate stops the sibling upload loops of one group from
  retrying at once; the upload slot is released during the POST so a hanging
  eFabrica cannot starve S3 uploads.
* **Abandon policy.** 400, 413, 414, 415 and 422 (the file is the problem), a
  missing or empty file, a low disk (captures must be freed so new recordings
  keep starting; checked before the per-key gate, and every 5 s while a loop
  waits for its retry, so it takes effect within seconds) and the 30th failed
  attempt abandon the step. Everything
  else is retried, including 401/403/404/405 and redirects (never followed),
  because an operator can fix a token or URL inside the window. Abandonment is
  never silent: `efabricaError` stays in the sidecar and `/api`,
  `recorder_efabrica_uploads_total{result="abandoned"}` counts it, an Error is
  logged, and the example alert fires. The audio is complete in S3 and can be
  sent by hand.
* **No backfill.** Sessions that completed their upload before the feature was
  enabled (or are only re-verified after a restart) are not posted.
* **Secrecy.** `EFABRICA_URL` must not contain `api_token`; the client scrubs
  the token (raw and query-escaped) from every error, and the recorder
  redacts again before logs, sidecars and `/api`. Neither value appears in
  metrics, the banner or warnings.
* **Metadata.** Title `{YYYY-MM-DD} {language} {home} x {away}` and a
  `Label: value` description are built from the recording facts and a few
  named `streamInfo` fields, with fallbacks; see the README.

**Amendment of ADR-0004.** `streamInfo` is still not validated and never
rejects an item, but it is no longer purely uninterpreted: a few named fields
(`language`, `homeParticipantName`, `awayParticipantName`,
`participantNames`, `sport`, `competition`, `commentator`, `streamType`,
`relayOf`, `timeStart`, `timeEnd`, `matchId`, `matchHash`, `streamId`) are read
leniently (any other type or a missing field is simply skipped) **for the
eFabrica title and description only**. The `.json` metadata document still
carries it verbatim.

## Alternatives considered

* **Durable outbox with a worker pool and job files** (a separate queue that
  survives restarts independently of the sessions). Rejected: far more
  machinery (job store, retention, kept-mode handling, concurrency control)
  than a POST-only side delivery needs; the session sidecar already is a
  durable per-recording state, and the retry reuses the existing upload loop.
* **Post before the S3 store, or in parallel.** Rejected: an eFabrica outage
  could then delay or lose the primary artifact.
* **Treat every failure as retryable, or every 4xx as permanent.** Rejected:
  a bad file would retry for a day, while a wrong token fixed within hours
  would lose documents.

## Consequences

* During an eFabrica outage, captures whose audio is already in S3 stay on
  disk for up to about 24 h (bounded by the attempt cap and the low-disk
  rule); `uploads_pending` and disk usage rise meanwhile. Each retry downloads
  the whole object again (egress cost on AWS S3, free on R2).
* Duplicate documents are possible: after a merge that follows a delivery, for
  `-2`/`.aac` keys, in the crash window between a 2xx and the sidecar fsync,
  and when a timeout or shutdown hits after the server accepted the file.
* Success is judged by a 2xx status only; a 200 with an error body counts as
  delivered. The title is capped at 255 characters, the limit eFabrica
  confirmed (2026-12-03). The other server limits (size, description length,
  mime types) are unknown; the description is capped at 8000 characters as a
  guess.
* A wrong token or URL not fixed within about 24 h loses the eFabrica document
  of every recording of that period (counted and alerted, not re-sent).
* The retry gate is in memory: a restart triggers one immediate attempt (and
  one download) per pending recording.
* Renaming a `streamInfo` field on the API side silently degrades titles to
  the recording-name fallback.
