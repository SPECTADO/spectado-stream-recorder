---
spoor_id: cfd0fda3-0571-4d90-a381-4cb56a53bab6
adr: 9
title: An item removed from the schedule after its end still records until end + stopLate; only removal before the end stops at once
status: proposed
date: 2026-12-17
deciders: [ladislav.soukup@gmail.com]
drafted_from: [m15]
anchors: [internal/recorder/manager.go]
---
# An item removed from the schedule after its end still records until end + stopLate; only removal before the end stops at once

## Context
Schedulers drop ended items right away, which would cut off a long stopLate tail (for example 300 s) and finish the session with finishReason "removed". Such a session now finishes as "ended". MAX_SESSION_DURATION does not rotate during the tail, because without an item nothing would start the next part.

## Decision
We will let an item removed after its end keep recording until end + stopLate. Only removal before the end stops recording at once. The logic lives in `internal/recorder/manager.go`.

## Consequences
- Sessions removed during the stopLate tail finish as "ended" instead of "removed", and the full tail is recorded.
- Schedulers can keep dropping ended items immediately, so they need no change.
- Trade-off: a session can run up to stopLate beyond its item's end (for example 300 s).
- Trade-off: MAX_SESSION_DURATION does not rotate during the tail, so a long tail can run past the duration limit.

## Alternatives considered
- Require the scheduler to keep ended items until end + stopLate. Rejected.
