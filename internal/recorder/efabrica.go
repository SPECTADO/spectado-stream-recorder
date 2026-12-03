package recorder

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

// The eFabrica step (VAT-1030) runs inside the upload attempt, after the audio
// object is stored and before completeGroup: S3 always comes first, and an
// eFabrica problem can only delay the local cleanup of a capture, never block
// or change the stored object. Its outcome lives in the sidecars of every
// session of the object (Session.EFabrica*), its retry schedule is its own.

var (
	// maxEFabricaAttempts failed POSTs and the step is abandoned. With the
	// backoff below that is about a day, so one evening outage of eFabrica
	// does not cost the documents of every recording that finished meanwhile.
	// (vars so tests can shorten them)
	maxEFabricaAttempts = 30
	efabricaBackoffMin  = time.Minute
	efabricaBackoffMax  = time.Hour
)

const (
	// These keep a runaway streamInfo from producing a request the server
	// refuses (which would abandon the step). The title limit of 255
	// characters is confirmed by eFabrica; the description limit is a guess.
	maxEFabricaTitleRunes       = 255
	maxEFabricaDescriptionRunes = 8000
)

// efabricaBackoff is the wait after the n-th failed attempt (n >= 1):
// min(efabricaBackoffMin << (n-1), efabricaBackoffMax).
func efabricaBackoff(n int) time.Duration {
	d := efabricaBackoffMin
	for i := 1; i < n && d < efabricaBackoffMax; i++ {
		d *= 2
	}
	if d > efabricaBackoffMax {
		d = efabricaBackoffMax
	}
	return d
}

// efabricaRetryError means the audio is stored but its eFabrica document is
// not: the session stays finalized (its capture with it) and the loop retries
// after wait. It is not an S3 failure — no upload attempt, no failure metric,
// no S3 backoff — and it never wraps a PermanentError.
type efabricaRetryError struct {
	msg  string // redacted
	wait time.Duration
}

func (e *efabricaRetryError) Error() string { return "efabrica: " + e.msg }

// efabricaClient returns the installed client (nil = off).
func (m *Manager) efabricaClient() EFabrica {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.efab
}

// efabricaHold decides, before anything is read or downloaded, whether this
// attempt may POST at all. It returns the failed attempts so far (the highest
// over the members still pending) and done=true when the caller must return
// err instead of posting: the key's backoff has not expired (a sibling's loop
// already failed this step), or the disk is low and the step is given up so
// the captures can be deleted.
func (m *Manager) efabricaHold(ctx context.Context, members []*uploadMember, key, etag string,
	log *slog.Logger,
) (attempts int, done bool, err error) {
	last := ""
	m.mu.Lock()
	for _, mem := range members {
		if mem.s.EFabricaETag == "" && mem.s.EFabricaAttempts > attempts {
			attempts, last = mem.s.EFabricaAttempts, mem.s.EFabricaError
		}
	}
	until := m.efabNext[key]
	m.mu.Unlock()
	// Retrying keeps the captures on disk, and a low disk stops new
	// recordings: audio always wins. Checked before the gate, so a sibling's
	// backoff cannot postpone freeing the disk.
	if m.diskLow.Load() {
		return attempts, true, m.efabricaFailed(ctx, members, key, etag, attempts,
			errors.New("disk low; eFabrica upload abandoned to free the capture"), true, log)
	}
	// The gate is per object key: every session of the group has its own
	// upload loop, and without it each sibling would POST again at once and
	// burn the attempt cap N times faster.
	if wait := time.Until(until); wait > 0 {
		if last == "" {
			last = "waiting for the next eFabrica attempt"
		}
		// A member that joined after the failure (a part merged into the
		// object since) waits on the same step: mark it so, or it would age
		// the S3 signal (UploadStuck) although its audio is stored.
		m.mu.Lock()
		for _, mem := range members {
			s := mem.s
			if s.EFabricaETag != "" || s.EFabricaAttempts > 0 {
				continue
			}
			s.EFabricaAttempts = max(attempts, 1)
			s.EFabricaError = last
			if serr := s.save(); serr != nil {
				log.Warn("save sidecar while waiting for the eFabrica retry", "session", s.SessionID, "error", serr)
			}
		}
		m.mu.Unlock()
		return attempts, true, &efabricaRetryError{msg: last, wait: wait}
	}
	return attempts, false, nil
}

// efabricaDiskPoll is how often a loop waiting for an eFabrica retry checks
// for a low disk, so the step is abandoned (and the capture freed) promptly
// instead of after a backoff of up to an hour. (var so tests can shorten it)
var efabricaDiskPoll = 5 * time.Second

// waitEFabricaRetry sleeps d, or less once the disk is low (the next attempt
// then abandons the step). It returns false when ctx is done.
func (m *Manager) waitEFabricaRetry(ctx context.Context, d time.Duration) bool {
	deadline := time.NewTimer(d)
	defer deadline.Stop()
	tick := time.NewTicker(efabricaDiskPoll)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return false
		case <-deadline.C:
			return true
		case <-tick.C:
			if m.diskLow.Load() {
				return true
			}
		}
	}
}

// sendToEFabrica posts the object just stored under key (file is its local
// copy) and records the outcome on every member. nil means the step is
// finished (delivered, abandoned or off) and completeGroup may run.
func (m *Manager) sendToEFabrica(ctx context.Context, members []*uploadMember, key, etag, file, contentType string,
	sum objectSummary, duration time.Duration, size int64, log *slog.Logger,
) error {
	if m.efabricaClient() == nil {
		return nil
	}
	attempts, done, err := m.efabricaHold(ctx, members, key, etag, log)
	if done {
		return err
	}
	return m.postToEFabrica(ctx, members, key, etag, file, contentType, sum, duration, size, attempts, log)
}

// ensureEFabrica is the step for an attempt that stored nothing (every member
// is already in the object): an earlier attempt stored it and then failed on
// eFabrica, or died before recording the outcome. It posts only when some
// member has no recorded outcome and either never completed its upload or has
// a retry of this step pending, so a normal re-verify (and a recording
// uploaded before the feature) costs no download and no document. The local file is gone or a remuxed copy is not at hand,
// so the stored object is downloaded (If-Match on the HEAD's ETag).
func (m *Manager) ensureEFabrica(ctx context.Context, members []*uploadMember, key string, info ObjectInfo,
	sum objectSummary, dir, tmpID string, log *slog.Logger,
) error {
	if m.efabricaClient() == nil {
		return nil
	}
	need := false
	m.mu.Lock()
	for _, mem := range members {
		// A step this feature left retrying continues whatever UploadedAt
		// says (a re-upload of an uploaded session failed on eFabrica).
		if mem.s.EFabricaETag == "" && (mem.s.UploadedAt == nil || mem.s.EFabricaAttempts > 0) {
			need = true
		}
	}
	m.mu.Unlock()
	if !need {
		return nil
	}
	attempts, done, err := m.efabricaHold(ctx, members, key, info.ETag, log)
	if done {
		return err
	}
	if free, ok := m.freeDisk(); ok && free < uint64(info.Size+m.cfg.MinFreeDiskBytes) {
		return m.efabricaFailed(ctx, members, key, info.ETag, attempts,
			fmt.Errorf("not enough free disk to fetch the object (%d bytes free, %d needed)", free, info.Size+m.cfg.MinFreeDiskBytes),
			false, log)
	}

	// A dot-file with .tmp- in its name: scanSessions reaps it after a crash.
	tmp := filepath.Join(dir, ".tmp-efabrica-"+tmpID+path.Ext(key))
	defer os.Remove(tmp)
	dctx, cancel := context.WithTimeout(ctx, m.transferDeadline(info.Size))
	err = m.up.Download(dctx, key, info.ETag, tmp)
	cancel()
	if err != nil {
		if errors.Is(err, ErrObjectChanged) {
			return err // the object moved: the loop HEADs it again at once
		}
		return fmt.Errorf("download %s for eFabrica: %w", key, err)
	}
	contentType := objectContentType
	if strings.HasSuffix(key, ".aac") {
		contentType = fallbackContentType
	}
	// The duration is not known without probing; the description omits it.
	return m.postToEFabrica(ctx, members, key, info.ETag, tmp, contentType, sum, 0, info.Size, attempts, log)
}

// postToEFabrica does the POST itself and records its outcome.
func (m *Manager) postToEFabrica(ctx context.Context, members []*uploadMember, key, etag, file, contentType string,
	sum objectSummary, duration time.Duration, size int64, attempts int, log *slog.Logger,
) error {
	client := m.efabricaClient()
	loc := m.cfg.KeyDateLocation
	if loc == nil {
		loc = time.UTC
	}
	doc := EFabricaDocument{
		Path:        file,
		FileName:    path.Base(key),
		ContentType: contentType,
		Title:       efabricaTitle(sum, loc),
		Description: efabricaDescription(sum, key, duration, loc),
		SourceName:  path.Base(key),
	}

	// The POST runs without an upload slot so a hanging eFabrica cannot starve
	// the S3 uploads of other recordings. uploadOnce runs only inside
	// uploadLoop, which holds a slot, and gets it back before returning; a
	// loop waiting for a slot holds no key lock it would need from us.
	pctx, cancel := context.WithTimeout(ctx, m.transferDeadline(size))
	t0 := time.Now()
	<-m.uploadSem
	resp, err := client.Post(pctx, doc)
	m.uploadSem <- struct{}{}
	cancel()
	took := time.Since(t0)
	if err != nil {
		return m.efabricaFailed(ctx, members, key, etag, attempts, err, false, log)
	}

	now := time.Now()
	m.mu.Lock()
	for _, mem := range members {
		s := mem.s
		s.EFabricaETag = etag
		s.EFabricaUploadedAt = &now
		s.EFabricaAttempts = 0
		s.EFabricaError = ""
		// Fsynced before completeGroup: a crash in between must not post again.
		if err := s.save(); err != nil {
			log.Warn("save sidecar after the eFabrica upload", "session", s.SessionID, "error", err)
		}
	}
	delete(m.efabNext, key)
	m.mu.Unlock()
	m.met.EFabricaUploadsTotal.WithLabelValues("success").Inc()
	log.Info("posted to eFabrica", "bytes", size, "took", took.Truncate(time.Millisecond).String(),
		"title", doc.Title, "response", redactLine(resp))
	return nil
}

// efabricaFailed records one failed eFabrica attempt on every member and
// decides between a retry (efabricaRetryError) and giving up (nil, so
// completeGroup runs: the audio is stored, only the document is lost).
func (m *Manager) efabricaFailed(ctx context.Context, members []*uploadMember, key, etag string, attempts int,
	err error, giveUp bool, log *slog.Logger,
) error {
	if ctx.Err() != nil {
		// Shutdown, not a failure of eFabrica: nothing is counted, the next
		// start tries again.
		return ctx.Err()
	}
	msg := redactLine(err.Error())
	attempts++
	var perm *PermanentError
	giveUp = giveUp || errors.As(err, &perm) || attempts >= maxEFabricaAttempts || m.diskLow.Load()

	m.mu.Lock()
	for _, mem := range members {
		s := mem.s
		// The step is about the version just stored: a member that was
		// delivered with an earlier version is pending again with the others.
		s.EFabricaUploadedAt = nil
		s.EFabricaETag = ""
		if giveUp {
			s.EFabricaETag = etag
		}
		s.EFabricaAttempts = attempts
		s.EFabricaError = msg
		if serr := s.save(); serr != nil {
			log.Warn("save sidecar after the eFabrica failure", "session", s.SessionID, "error", serr)
		}
	}
	var wait time.Duration
	if giveUp {
		delete(m.efabNext, key)
	} else {
		wait = efabricaBackoff(attempts)
		m.efabNext[key] = time.Now().Add(wait)
	}
	m.mu.Unlock()
	m.met.EFabricaUploadsTotal.WithLabelValues("failure").Inc()

	if giveUp {
		m.met.EFabricaUploadsTotal.WithLabelValues("abandoned").Inc()
		log.Error("eFabrica upload abandoned; the recording is stored in S3 without an eFabrica document",
			"error", msg, "attempts", attempts)
		return nil
	}
	log.Warn("eFabrica upload failed", "error", msg, "attempt", attempts, "retryIn", wait.String())
	return &efabricaRetryError{msg: msg, wait: wait}
}

// ---------------------------------------------------------------------------
// title and description
// ---------------------------------------------------------------------------

// The keys of streamInfo (opaque, owned by the schedule's CMS; ADR 0004) that
// the title and description read by name. Every other top-level key with a
// scalar value is appended to the description, sorted.
var efabricaConsumedKeys = map[string]bool{
	"homeParticipantName": true, "awayParticipantName": true, "participantNames": true,
	"sport": true, "competition": true, "language": true, "commentator": true,
	"commentatorNameOverridden": true, "streamType": true, "relayOf": true,
	"timeStart": true, "timeEnd": true, "matchId": true, "matchHash": true, "streamId": true,
}

// streamFields reads streamInfo leniently: anything but a JSON object
// (invalid, null, an array, a string) is simply no fields.
func streamFields(raw json.RawMessage) map[string]any {
	out := map[string]any{}
	if len(bytes.TrimSpace(raw)) == 0 {
		return out
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		return out
	}
	if obj, ok := v.(map[string]any); ok {
		return obj
	}
	return out
}

// fieldString renders one streamInfo value as a single line: strings
// (whitespace runs collapsed), numbers as written, bools, and an object by
// its "name". Everything else is "".
func fieldString(v any) string {
	switch t := v.(type) {
	case string:
		return strings.Join(strings.Fields(t), " ")
	case json.Number:
		return t.String()
	case bool:
		if t {
			return "true"
		}
		return "false"
	case map[string]any:
		return fieldString(t["name"])
	}
	return ""
}

// efabricaTeams is the match as "home x away", else participantNames.
func efabricaTeams(f map[string]any) string {
	home, away := fieldString(f["homeParticipantName"]), fieldString(f["awayParticipantName"])
	if home != "" && away != "" {
		return home + " x " + away
	}
	return fieldString(f["participantNames"])
}

// efabricaDate is the day of the recording as in its object key's date folder
// (the scheduled start in KEY_DATE_TZ).
func efabricaDate(sum objectSummary, loc *time.Location) string {
	t := sum.schedStart
	if t.IsZero() {
		t = sum.sessStart
	}
	if t.IsZero() {
		t = time.Now()
	}
	return t.In(loc).Format("2006-01-02")
}

// efabricaTitle is "{date} {language} {home} x {away}" with the empty parts
// left out; the teams fall back to participantNames, the recording's name and
// its id.
func efabricaTitle(sum objectSummary, loc *time.Location) string {
	f := streamFields(sum.streamInfo)
	teams := efabricaTeams(f)
	if teams == "" {
		teams = strings.Join(strings.Fields(sum.name), " ")
	}
	if teams == "" {
		teams = sum.recordingID
	}
	var parts []string
	for _, p := range []string{efabricaDate(sum, loc), fieldString(f["language"]), teams} {
		if p != "" {
			parts = append(parts, p)
		}
	}
	return truncateRunes(strings.Join(parts, " "), maxEFabricaTitleRunes)
}

// efabricaDescription is one "Label: value" line per known fact, in a fixed
// order, then every other scalar streamInfo key sorted. Lines without a value
// are left out; the source URL never appears.
func efabricaDescription(sum objectSummary, key string, duration time.Duration, loc *time.Location) string {
	f := streamFields(sum.streamInfo)
	var lines []string
	add := func(label, value string) {
		if value != "" {
			lines = append(lines, label+": "+value)
		}
	}
	span := func(a, b time.Time) string {
		var ends []string
		for _, t := range []time.Time{a, b} {
			if !t.IsZero() {
				ends = append(ends, t.In(loc).Format(time.RFC3339))
			}
		}
		return strings.Join(ends, " – ")
	}

	add("Match", efabricaTeams(f))
	add("Sport", fieldString(f["sport"]))
	add("Competition", fieldString(f["competition"]))
	add("Language", fieldString(f["language"]))
	add("Commentator", fieldString(f["commentator"]))
	streamType := fieldString(f["streamType"])
	if relay := fieldString(f["relayOf"]); streamType != "" && relay != "" {
		streamType += " (relay of " + relay + ")"
	}
	add("Stream type", streamType)
	add("Match start", fieldString(f["timeStart"]))
	add("Match end", fieldString(f["timeEnd"]))
	add("Match ID", fieldString(f["matchId"]))
	add("Match hash", fieldString(f["matchHash"]))
	add("Stream ID", fieldString(f["streamId"]))
	add("Recording", strings.Join(strings.Fields(sum.name), " "))
	add("Recording ID", sum.recordingID)
	add("Scheduled", span(sum.schedStart, sum.schedEnd))
	add("Recorded", span(sum.sessStart, sum.sessEnd))
	if duration > 0 {
		add("Duration", duration.Round(time.Second).String())
	}
	if sum.parts > 1 {
		add("Parts", fmt.Sprint(sum.parts))
	}
	add("File", key)

	extra := make([]string, 0, len(f))
	for k := range f {
		if !efabricaConsumedKeys[k] {
			extra = append(extra, k)
		}
	}
	sort.Strings(extra)
	for _, k := range extra {
		add(strings.Join(strings.Fields(k), " "), fieldString(f[k]))
	}
	return truncateRunes(strings.Join(lines, "\n"), maxEFabricaDescriptionRunes)
}

// truncateRunes cuts s to at most n runes.
func truncateRunes(s string, n int) string {
	if utf8.RuneCountInString(s) <= n {
		return s
	}
	r := []rune(s)
	return string(r[:n])
}
