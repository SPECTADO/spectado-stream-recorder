# Architecture Decision Records

| ADR | Title | Status |
|---|---|---|
| [0001](0001-m4a-single-object-per-recording.md) | Remux to .m4a and merge every recording into one bucket object | Accepted |
| [0002](0002-optional-video-companion.md) | Optional `.mp4` video companion next to the `.m4a` (`RECORD_VIDEO`) | Accepted |
| [0003](0003-json-metadata-document.md) | `.json` metadata document next to every recording | Accepted |
| [0004](0004-opaque-stream-info.md) | Opaque `streamInfo` from the schedule into the metadata document | Accepted |
| [0005](0005-efabrica-document-upload.md) | Also post every stored recording to the eFabrica document API (S3 first, own retry) | Accepted |
