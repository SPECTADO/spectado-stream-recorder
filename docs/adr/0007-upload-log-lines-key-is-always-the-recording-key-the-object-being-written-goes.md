---
spoor_id: 6c056a94-4003-4124-a2b6-ac1ec70b0b9d
adr: 7
title: 'Upload log lines: "key" is always the recording key; the object being written goes in objectKey / metadataKey'
status: proposed
date: 2026-12-02
deciders: [ladislav.soukup@gmail.com]
drafted_from: [m9]
tags: [logging]
anchors: [internal/recorder/upload.go, internal/recorder/efabrica.go]
---
# Upload log lines: "key" is always the recording key; the object being written goes in objectKey / metadataKey

## Context
The upload logger carries "key" through `With()`, so any log line that also added "key" emitted a duplicate JSON field. Log pipelines kept only one of the duplicates, and the object keys for `.json`, `.aac` and `.mp4` files were lost. The logger is set up in `uploadOnce` in `internal/recorder/upload.go`.

## Decision
We will log the object being written as `objectKey` in `putObject`, `putVideo` and the fallback path, and as `metadataKey` in `putMetadata`. The `key` field remains only as the recording key from `With()`, and the redundant `key` fields are removed from the upload-finished and eFabrica lines.

## Consequences
- Each log line has one unambiguous value per field, so the object keys for `.json`, `.aac` and `.mp4` files are no longer lost.
- `TestUploadLogsHaveNoDuplicateFields` guards against duplicate fields returning.
- Trade-off: monitoring queries on "object stored" and "metadata document stored" must be updated to use `objectKey` and `metadataKey`.
