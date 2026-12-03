package recorder

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/spectado/stream-recorder/internal/config"
	"github.com/spectado/stream-recorder/internal/metrics"
)

// efabricaCall is one POST the fake received, with the file as it was then.
type efabricaCall struct {
	doc  EFabricaDocument
	body []byte
	at   time.Time
}

// fakeEFabrica stands in for the eFabrica client (internal/efabrica imports
// this package, so the real one cannot be used here). It reads the file inside
// Post, like the real client streams it, so a test sees exactly what would
// have been sent.
type fakeEFabrica struct {
	mu    sync.Mutex
	calls []efabricaCall
	errs  []error
	// blockAt (1-based call number; 0 = every call) blocks while block is
	// non-nil, until it is closed or ctx is done.
	block   chan struct{}
	blockAt int
}

func (f *fakeEFabrica) Post(ctx context.Context, d EFabricaDocument) (string, error) {
	body, rerr := os.ReadFile(d.Path)
	f.mu.Lock()
	f.calls = append(f.calls, efabricaCall{doc: d, body: body, at: time.Now()})
	n := len(f.calls)
	var err error
	if len(f.errs) > 0 {
		err, f.errs = f.errs[0], f.errs[1:]
	}
	block := f.block
	if f.blockAt != 0 && f.blockAt != n {
		block = nil
	}
	f.mu.Unlock()
	if rerr != nil {
		return "", rerr
	}
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
	if err != nil {
		return "", err
	}
	return `{"id":1}`, nil
}

func (f *fakeEFabrica) setErrs(errs ...error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.errs = errs
}

func (f *fakeEFabrica) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

func (f *fakeEFabrica) all() []efabricaCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]efabricaCall(nil), f.calls...)
}

// shortEFabrica makes the eFabrica retry schedule test-sized.
func shortEFabrica(t *testing.T, backoff time.Duration, attempts int) {
	t.Helper()
	oldMin, oldMax, oldN := efabricaBackoffMin, efabricaBackoffMax, maxEFabricaAttempts
	efabricaBackoffMin, efabricaBackoffMax, maxEFabricaAttempts = backoff, backoff, attempts
	t.Cleanup(func() { efabricaBackoffMin, efabricaBackoffMax, maxEFabricaAttempts = oldMin, oldMax, oldN })
}

// newEFabricaManager is newRecoverManager with an eFabrica fake installed and
// an optional config tweak (applied before NewManager sizes its semaphores).
func newEFabricaManager(t *testing.T, dir string, up Uploader, tweak func(*config.Config)) (*Manager, *fakeRemuxer, *fakeEFabrica) {
	t.Helper()
	cfg := testConfig(dir, "ffmpeg")
	if tweak != nil {
		tweak(cfg)
	}
	m := NewManager(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)), metrics.New("test"), up, "test")
	rx := newFakeRemuxer()
	m.SetRemuxer(rx)
	ef := &fakeEFabrica{}
	m.SetEFabrica(ef)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		m.Shutdown(ctx)
	})
	return m, rx, ef
}

// session returns a snapshot of the manager's session (copied under the lock).
func (m *Manager) session(sid string) Session {
	m.mu.Lock()
	defer m.mu.Unlock()
	return *m.sessions[sid]
}

// withStreamInfo sets the session's streamInfo on disk.
func withStreamInfo(t *testing.T, s *Session, info string) {
	t.Helper()
	s.StreamInfo = json.RawMessage(info)
	if err := s.save(); err != nil {
		t.Fatal(err)
	}
}

func gaugeValue(t *testing.T, m *Manager, name string) float64 {
	t.Helper()
	fams, err := m.met.Registry.Gather()
	if err != nil {
		t.Fatal(err)
	}
	for _, fam := range fams {
		if fam.GetName() == name && len(fam.GetMetric()) > 0 {
			return fam.GetMetric()[0].GetGauge().GetValue()
		}
	}
	t.Fatalf("gauge %s not found", name)
	return 0
}

func storedManifest(sid string, start time.Time) map[string]string {
	return map[string]string{
		"recording-id":       "a",
		"sessions":           sessionDigest(sid),
		"parts":              "1",
		"last-session-start": start.UTC().Format(time.RFC3339),
	}
}

const fullStreamInfo = `{"language":"cs","homeParticipantName":"Sparta Praha","awayParticipantName":"Slavia Praha",` +
	`"participantNames":"Sparta Praha - Slavia Praha","sport":{"id":1,"name":"Football"},` +
	`"competition":{"name":"Chance Liga"},"commentator":"Jan Novák","commentatorNameOverridden":true,` +
	`"streamType":"commentator","timeStart":"2026-09-02T18:45:00Z","matchId":123456,"matchHash":"AbCd1234",` +
	`"streamId":"s-42"}`

// ---------------------------------------------------------------------------
// title and description
// ---------------------------------------------------------------------------

func TestEFabricaTitle(t *testing.T) {
	start := time.Date(2026, 9, 2, 18, 30, 0, 0, time.UTC)
	base := objectSummary{recordingID: "match-123456-cs", name: "Test a", schedStart: start, sessStart: start}
	prague, err := time.LoadLocation("Europe/Prague")
	if err != nil {
		t.Fatal(err)
	}
	long := strings.Repeat("ř", 300)
	cases := []struct {
		name string
		info string
		mod  func(*objectSummary)
		loc  *time.Location
		want string
	}{
		{"full streamInfo", fullStreamInfo, nil, nil, "2026-09-02 cs Sparta Praha x Slavia Praha"},
		{"no language", `{"homeParticipantName":"Sparta Praha","awayParticipantName":"Slavia Praha"}`, nil, nil,
			"2026-09-02 Sparta Praha x Slavia Praha"},
		{"only participantNames", `{"language":"cs","participantNames":"Sparta Praha - Slavia Praha"}`, nil, nil,
			"2026-09-02 cs Sparta Praha - Slavia Praha"},
		{"one team only", `{"language":"cs","homeParticipantName":"Sparta Praha"}`, nil, nil, "2026-09-02 cs Test a"},
		{"no streamInfo", "", nil, nil, "2026-09-02 Test a"},
		{"empty name", "", func(s *objectSummary) { s.name = "" }, nil, "2026-09-02 match-123456-cs"},
		{"invalid JSON", `{"language":`, nil, nil, "2026-09-02 Test a"},
		{"array", `[1,2]`, nil, nil, "2026-09-02 Test a"},
		{"string", `"x"`, nil, nil, "2026-09-02 Test a"},
		{"null", `null`, nil, nil, "2026-09-02 Test a"},
		{"numbers and bools", `{"language":7,"homeParticipantName":true,"awayParticipantName":1.5}`, nil, nil,
			"2026-09-02 7 true x 1.5"},
		{"newlines collapsed", `{"homeParticipantName":"Sparta\r\nPraha","awayParticipantName":"Slavia\tPraha"}`, nil, nil,
			"2026-09-02 Sparta Praha x Slavia Praha"},
		{"KEY_DATE_TZ next day", "", func(s *objectSummary) {
			s.schedStart = time.Date(2026, 9, 2, 23, 30, 0, 0, time.UTC)
		}, prague, "2026-09-03 Test a"},
		{"zero schedStart uses sessStart", "", func(s *objectSummary) {
			s.schedStart = time.Time{}
			s.sessStart = time.Date(2026, 9, 5, 10, 0, 0, 0, time.UTC)
		}, nil, "2026-09-05 Test a"},
		{"cut to 255 runes", "", func(s *objectSummary) { s.name = long }, nil, string([]rune("2026-09-02 " + long)[:255])},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sum := base
			sum.streamInfo = json.RawMessage(tc.info)
			if tc.mod != nil {
				tc.mod(&sum)
			}
			loc := tc.loc
			if loc == nil {
				loc = time.UTC
			}
			if got := efabricaTitle(sum, loc); got != tc.want {
				t.Fatalf("title = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestEFabricaDescription(t *testing.T) {
	prague, err := time.LoadLocation("Europe/Prague")
	if err != nil {
		t.Fatal(err)
	}
	schedStart := time.Date(2026, 9, 2, 18, 30, 0, 0, time.UTC)
	sessStart := time.Date(2026, 9, 2, 18, 25, 3, 0, time.UTC)
	sum := objectSummary{
		recordingID: "match-123456-cs", name: "Sparta Praha - Slavia Praha (cs)",
		source:     "https://cdn.example/live.m3u8?token=x",
		schedStart: schedStart, schedEnd: schedStart.Add(135 * time.Minute),
		sessStart: sessStart, sessEnd: time.Date(2026, 9, 2, 20, 50, 0, 0, time.UTC),
		parts: 1, streamInfo: json.RawMessage(fullStreamInfo),
	}
	key := "recordings/2026-09-02/match-123456-cs.m4a"
	want := strings.Join([]string{
		"Match: Sparta Praha x Slavia Praha",
		"Sport: Football",
		"Competition: Chance Liga",
		"Language: cs",
		"Commentator: Jan Novák",
		"Stream type: commentator",
		"Match start: 2026-09-02T18:45:00Z",
		"Match ID: 123456",
		"Match hash: AbCd1234",
		"Stream ID: s-42",
		"Recording: Sparta Praha - Slavia Praha (cs)",
		"Recording ID: match-123456-cs",
		"Scheduled: 2026-09-02T20:30:00+02:00 – 2026-09-02T22:45:00+02:00",
		"Recorded: 2026-09-02T20:25:03+02:00 – 2026-09-02T22:50:00+02:00",
		"Duration: 2h24m57s",
		"File: recordings/2026-09-02/match-123456-cs.m4a",
	}, "\n")
	got := efabricaDescription(sum, key, 2*time.Hour+24*time.Minute+56*time.Second+600*time.Millisecond, prague)
	if got != want {
		t.Fatalf("description:\n%s\nwant:\n%s", got, want)
	}
	if strings.Contains(got, "cdn.example") {
		t.Fatal("the source URL must not be in the description")
	}

	t.Run("relay, end, parts, extras, no duration", func(t *testing.T) {
		s := sum
		s.parts = 3
		s.streamInfo = json.RawMessage(`{"participantNames":"A - B","streamType":"relay","relayOf":"s-1",` +
			`"timeEnd":"2026-09-02T20:30:00Z","zeta":"last\nline","alpha":2,"nested":{"x":1},"list":[1,2],` +
			`"empty":"","flag":false,"named":{"name":"N"}}`)
		got := efabricaDescription(s, key, 0, time.UTC)
		for _, line := range []string{"Match: A - B", "Stream type: relay (relay of s-1)", "Match end: 2026-09-02T20:30:00Z", "Parts: 3"} {
			if !strings.Contains(got, line+"\n") {
				t.Errorf("missing line %q in:\n%s", line, got)
			}
		}
		if !strings.HasSuffix(got, "File: "+key+"\nalpha: 2\nflag: false\nnamed: N\nzeta: last line") {
			t.Errorf("extras not appended sorted (objects, arrays and empty values skipped):\n%s", got)
		}
		for _, bad := range []string{"Duration:", "Sport:", "Language:", "nested", "list", "empty", "relayOf"} {
			if strings.Contains(got, bad) {
				t.Errorf("unexpected %q in:\n%s", bad, got)
			}
		}
	})
	t.Run("cut to 8000 runes", func(t *testing.T) {
		s := sum
		s.streamInfo = json.RawMessage(`{"commentator":"` + strings.Repeat("ž", 9000) + `"}`)
		if n := len([]rune(efabricaDescription(s, key, 0, time.UTC))); n != 8000 {
			t.Fatalf("description is %d runes, want 8000", n)
		}
	})
}

func TestEFabricaBackoff(t *testing.T) {
	want := []time.Duration{time.Minute, 2 * time.Minute, 4 * time.Minute, 8 * time.Minute, 16 * time.Minute,
		32 * time.Minute, time.Hour, time.Hour}
	for i, w := range want {
		if got := efabricaBackoff(i + 1); got != w {
			t.Errorf("backoff(%d) = %s, want %s", i+1, got, w)
		}
	}
}

// ---------------------------------------------------------------------------
// flow
// ---------------------------------------------------------------------------

func TestEFabricaPostedOnceWithTheStoredFile(t *testing.T) {
	dir := t.TempDir()
	start := time.Now().Add(-2 * time.Hour)
	key := start.UTC().Format("2006-01-02") + "/a.m4a"
	s := seedFinalized(t, dir, "a", "a_20260101T000000Z", start, key, 30)
	withStreamInfo(t, s, fullStreamInfo)

	up := &fakeUploader{}
	m, _, ef := newEFabricaManager(t, dir, up, nil)
	m.Recover()
	m.settle()

	calls := ef.all()
	if len(calls) != 1 {
		t.Fatalf("POSTs = %d, want 1", len(calls))
	}
	c := calls[0]
	obj := up.object(key)
	if obj == nil || !bytes.Equal(c.body, obj.body) {
		t.Fatal("the posted file is not the stored object")
	}
	if c.doc.SourceName != "a.m4a" || c.doc.FileName != "a.m4a" || c.doc.ContentType != "audio/mp4" {
		t.Fatalf("document = %+v", c.doc)
	}
	if want := start.UTC().Format("2006-01-02") + " cs Sparta Praha x Slavia Praha"; c.doc.Title != want {
		t.Fatalf("title = %q, want %q", c.doc.Title, want)
	}
	if !strings.Contains(c.doc.Description, "Duration: ") || !strings.Contains(c.doc.Description, "File: "+key) {
		t.Fatalf("description = %q", c.doc.Description)
	}
	got := m.session(s.SessionID)
	if got.State != StateUploaded || got.EFabricaETag == "" || got.EFabricaETag != got.UploadETag ||
		got.EFabricaUploadedAt == nil || got.EFabricaAttempts != 0 || got.EFabricaError != "" {
		t.Fatalf("sidecar = state %s efabrica %q/%v/%d/%q, upload etag %q", got.State, got.EFabricaETag,
			got.EFabricaUploadedAt, got.EFabricaAttempts, got.EFabricaError, got.UploadETag)
	}
	disk, err := loadSession(s.SidecarPath())
	if err != nil || disk.EFabricaUploadedAt == nil || disk.EFabricaETag != got.UploadETag {
		t.Fatalf("persisted sidecar: %v %+v", err, disk)
	}
	if n := counterValue(t, m, "recorder_efabrica_uploads_total", map[string]string{"result": "success"}); n != 1 {
		t.Fatalf("success metric = %v", n)
	}
}

func TestEFabricaTransientRetriesWithoutReuploadingAudio(t *testing.T) {
	shortEFabrica(t, 20*time.Millisecond, 30)
	dir := t.TempDir()
	start := time.Now().Add(-2 * time.Hour)
	key := start.UTC().Format("2006-01-02") + "/a.m4a"
	s := seedFinalized(t, dir, "a", "a_20260101T000000Z", start, key, 30)

	up := &fakeUploader{}
	m, _, ef := newEFabricaManager(t, dir, up, nil)
	boom := errors.New("HTTP 503: unavailable")
	ef.setErrs(boom, boom)
	release := make(chan struct{})
	ef.mu.Lock()
	ef.block, ef.blockAt = release, 3
	ef.mu.Unlock()
	m.Recover()

	waitFor(t, 5*time.Second, "third POST", func() bool { return ef.count() == 3 })
	// While the step is retried the audio is stored but the capture stays.
	if _, err := os.Stat(s.FilePath()); err != nil {
		t.Fatalf("capture removed before the eFabrica step finished: %v", err)
	}
	if got := m.session(s.SessionID); got.State == StateUploaded || got.EFabricaAttempts != 2 ||
		!strings.Contains(got.EFabricaError, "503") {
		t.Fatalf("while retrying: state %s attempts %d error %q", got.State, got.EFabricaAttempts, got.EFabricaError)
	}
	close(release)
	m.settle()

	if up.count() != 1 {
		t.Fatalf("media puts = %d, want 1 (the audio is never uploaded again)", up.count())
	}
	obj := up.object(key)
	for i, c := range ef.all() {
		if !bytes.Equal(c.body, obj.body) {
			t.Fatalf("POST %d did not send the stored object", i+1)
		}
	}
	got := m.session(s.SessionID)
	if got.State != StateUploaded || got.LastError != "" || got.EFabricaUploadedAt == nil || got.EFabricaAttempts != 0 {
		t.Fatalf("final: state %s lastError %q efabrica %v/%d", got.State, got.LastError, got.EFabricaUploadedAt, got.EFabricaAttempts)
	}
	if _, err := os.Stat(s.FilePath()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("capture should be removed at the end: %v", err)
	}
	if n := counterValue(t, m, "recorder_uploads_total", map[string]string{"result": "failure"}); n != 0 {
		t.Fatalf("S3 failure metric = %v, want 0", n)
	}
	if n := counterValue(t, m, "recorder_upload_retries_total", nil); n != 0 {
		t.Fatalf("S3 retries metric = %v, want 0", n)
	}
	if n := counterValue(t, m, "recorder_efabrica_uploads_total", map[string]string{"result": "failure"}); n != 2 {
		t.Fatalf("eFabrica failure metric = %v, want 2", n)
	}
	if up.downloads != 2 {
		t.Fatalf("downloads = %d, want 2 (one per retry)", up.downloads)
	}
}

func TestEFabricaPermanentKeepsTheAudio(t *testing.T) {
	dir := t.TempDir()
	start := time.Now().Add(-2 * time.Hour)
	key := start.UTC().Format("2006-01-02") + "/a.m4a"
	s := seedFinalized(t, dir, "a", "a_20260101T000000Z", start, key, 30)

	up := &fakeUploader{}
	m, _, ef := newEFabricaManager(t, dir, up, nil)
	ef.setErrs(&PermanentError{Err: errors.New("HTTP 422: title too long")})
	m.Recover()
	m.settle()

	got := m.session(s.SessionID)
	if got.State != StateUploaded || !strings.Contains(got.EFabricaError, "422") || got.EFabricaETag == "" ||
		got.EFabricaUploadedAt != nil {
		t.Fatalf("state %s efabrica %q/%v error %q", got.State, got.EFabricaETag, got.EFabricaUploadedAt, got.EFabricaError)
	}
	if ef.count() != 1 || up.object(key) == nil {
		t.Fatalf("POSTs = %d, object stored %v", ef.count(), up.object(key) != nil)
	}
	if n := counterValue(t, m, "recorder_efabrica_uploads_total", map[string]string{"result": "abandoned"}); n != 1 {
		t.Fatalf("abandoned metric = %v", n)
	}
	var view RecordingView
	for _, v := range m.Recordings() {
		if v.SessionID == s.SessionID {
			view = v
		}
	}
	if !view.EFabricaAbandoned || view.EFabricaError == "" || view.EFabricaUploadedAt != nil {
		t.Fatalf("view = abandoned %v error %q", view.EFabricaAbandoned, view.EFabricaError)
	}
}

func TestEFabricaGivesUpAfterMaxAttempts(t *testing.T) {
	shortEFabrica(t, 10*time.Millisecond, 3)
	dir := t.TempDir()
	start := time.Now().Add(-2 * time.Hour)
	key := start.UTC().Format("2006-01-02") + "/a.m4a"
	s := seedFinalized(t, dir, "a", "a_20260101T000000Z", start, key, 30)

	up := &fakeUploader{}
	m, _, ef := newEFabricaManager(t, dir, up, nil)
	boom := errors.New("HTTP 500: down")
	ef.setErrs(boom, boom, boom, boom, boom)
	m.Recover()
	m.settle()

	got := m.session(s.SessionID)
	if ef.count() != 3 || got.State != StateUploaded || got.EFabricaAttempts != 3 || got.EFabricaETag == "" {
		t.Fatalf("POSTs %d state %s attempts %d etag %q", ef.count(), got.State, got.EFabricaAttempts, got.EFabricaETag)
	}
	if n := counterValue(t, m, "recorder_efabrica_uploads_total", map[string]string{"result": "abandoned"}); n != 1 {
		t.Fatalf("abandoned metric = %v", n)
	}
}

// TestEFabricaSiblingLoopsShareOneBackoff: every session of an object has its
// own upload loop; after one fails on eFabrica the others must wait for the
// same backoff instead of posting again at once.
func TestEFabricaSiblingLoopsShareOneBackoff(t *testing.T) {
	const backoff = 150 * time.Millisecond
	shortEFabrica(t, backoff, 30)
	dir := t.TempDir()
	start := time.Now().Add(-3 * time.Hour)
	key := start.UTC().Format("2006-01-02") + "/a.m4a"
	first := seedFinalized(t, dir, "a", "a_20260101T000000Z", start, key, 30)
	second := seedFinalized(t, dir, "a", "a_20260101T010000Z", start.Add(time.Hour), key, 30)

	up := &fakeUploader{}
	m, _, ef := newEFabricaManager(t, dir, up, nil)
	boom := errors.New("HTTP 502: bad gateway")
	ef.setErrs(boom, boom)
	m.Recover()
	m.settle()

	calls := ef.all()
	if len(calls) != 3 {
		t.Fatalf("POSTs = %d, want 3 (two failures, one success)", len(calls))
	}
	for i := 1; i < len(calls); i++ {
		if gap := calls[i].at.Sub(calls[i-1].at); gap < backoff {
			t.Fatalf("POST %d came %s after the previous one, inside the %s backoff", i+1, gap, backoff)
		}
	}
	if n := counterValue(t, m, "recorder_efabrica_uploads_total", map[string]string{"result": "failure"}); n != 2 {
		t.Fatalf("failure metric = %v, want 2 (a gated sibling counts nothing)", n)
	}
	for _, s := range []*Session{first, second} {
		if got := m.session(s.SessionID); got.State != StateUploaded || got.EFabricaUploadedAt == nil {
			t.Fatalf("%s: state %s", s.SessionID, got.State)
		}
	}
	if up.count() != 1 {
		t.Fatalf("media puts = %d, want 1", up.count())
	}
}

func TestEFabricaResumesAfterRestart(t *testing.T) {
	shortEFabrica(t, time.Hour, 30)
	dir := t.TempDir()
	start := time.Now().Add(-2 * time.Hour)
	key := start.UTC().Format("2006-01-02") + "/a.m4a"
	s := seedFinalized(t, dir, "a", "a_20260101T000000Z", start, key, 30)

	up := &fakeUploader{}
	m1, _, ef1 := newEFabricaManager(t, dir, up, nil)
	ef1.setErrs(errors.New("HTTP 503: unavailable"))
	m1.Recover()
	waitFor(t, 5*time.Second, "first failure recorded", func() bool {
		got := m1.session(s.SessionID)
		return got.EFabricaAttempts == 1 && got.State == StateFinalized
	})
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	m1.Shutdown(ctx)
	cancel()

	m2, _, ef2 := newEFabricaManager(t, dir, up, nil)
	m2.Recover()
	m2.settle()

	if ef2.count() != 1 || up.downloads != 1 || up.count() != 1 {
		t.Fatalf("after restart: POSTs %d downloads %d media puts %d, want 1/1/1", ef2.count(), up.downloads, up.count())
	}
	if !bytes.Equal(ef2.all()[0].body, up.object(key).body) {
		t.Fatal("the resumed POST did not send the stored object")
	}
	if got := m2.session(s.SessionID); got.State != StateUploaded || got.EFabricaUploadedAt == nil {
		t.Fatalf("state %s efabrica %v", got.State, got.EFabricaUploadedAt)
	}
}

// TestEFabricaNoDuplicateAfterCrash: the outcome was saved, then the process
// died before completeGroup; the next start finds it and posts nothing.
func TestEFabricaNoDuplicateAfterCrash(t *testing.T) {
	dir := t.TempDir()
	start := time.Now().Add(-2 * time.Hour)
	key := start.UTC().Format("2006-01-02") + "/a.m4a"
	s := seedFinalized(t, dir, "a", "a_20260101T000000Z", start, key, 30)
	up := &fakeUploader{}
	up.seed(key, adtsStream(30), storedManifest(s.SessionID, start))
	now := time.Now()
	s.State = StateUploading
	s.EFabricaETag = up.object(key).etag
	s.EFabricaUploadedAt = &now
	if err := s.save(); err != nil {
		t.Fatal(err)
	}

	m, _, ef := newEFabricaManager(t, dir, up, nil)
	m.Recover()
	m.settle()

	if ef.count() != 0 || up.downloads != 0 {
		t.Fatalf("POSTs %d downloads %d, want 0/0", ef.count(), up.downloads)
	}
	if got := m.session(s.SessionID); got.State != StateUploaded {
		t.Fatalf("state = %s", got.State)
	}
}

// TestEFabricaReverifyDoesNotRepost: an uploaded session whose capture is
// still on disk is re-verified on start. It never posts — neither after a
// later merge changed the object (older eFabrica ETag) nor for a recording
// uploaded before eFabrica was enabled (no fields at all).
func TestEFabricaReverifyDoesNotRepost(t *testing.T) {
	for name, delivered := range map[string]bool{"older version delivered": true, "uploaded before the feature": false} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			start := time.Now().Add(-2 * time.Hour)
			key := start.UTC().Format("2006-01-02") + "/a.m4a"
			s := seedFinalized(t, dir, "a", "a_20260101T000000Z", start, key, 30)
			up := &fakeUploader{}
			up.seed(key, adtsStream(30), storedManifest(s.SessionID, start))
			now := time.Now()
			s.State = StateUploaded
			s.UploadedAt = &now
			s.UploadETag = "etag-older"
			if delivered {
				s.EFabricaETag = "etag-older"
				s.EFabricaUploadedAt = &now
			}
			if err := s.save(); err != nil {
				t.Fatal(err)
			}

			m, _, ef := newEFabricaManager(t, dir, up, nil)
			m.Recover()
			m.settle()

			if ef.count() != 0 || up.downloads != 0 {
				t.Fatalf("POSTs %d downloads %d, want 0/0", ef.count(), up.downloads)
			}
			if _, err := os.Stat(s.FilePath()); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("re-verified capture should be removed: %v", err)
			}
		})
	}
}

func TestEFabricaMergePostsTheMergedObject(t *testing.T) {
	dir := t.TempDir()
	start := time.Now().Add(-2 * time.Hour)
	key := start.UTC().Format("2006-01-02") + "/a.m4a"
	s := seedFinalized(t, dir, "a", "a_20260101T000000Z", start, key, 30)
	up := &fakeUploader{}
	up.seed(key, adtsStream(20), map[string]string{
		"recording-id":       "a",
		"sessions":           "aaaaaaaa",
		"parts":              "1",
		"last-session-start": start.Add(-time.Hour).UTC().Format(time.RFC3339),
	})

	m, _, ef := newEFabricaManager(t, dir, up, nil)
	m.Recover()
	m.settle()

	calls := ef.all()
	if len(calls) != 1 {
		t.Fatalf("POSTs = %d, want 1", len(calls))
	}
	obj := up.object(key)
	if !bytes.Equal(calls[0].body, obj.body) || len(obj.body) != len(adtsStream(50)) {
		t.Fatalf("posted %d bytes, object %d bytes: want the merged object", len(calls[0].body), len(obj.body))
	}
	if !strings.Contains(calls[0].doc.Description, "\nParts: 2\n") {
		t.Fatalf("description = %q, want Parts: 2", calls[0].doc.Description)
	}
	if got := m.session(s.SessionID); got.EFabricaETag != obj.etag {
		t.Fatalf("eFabrica etag %q, object %q", got.EFabricaETag, obj.etag)
	}
}

func TestEFabricaRawFallback(t *testing.T) {
	dir := t.TempDir()
	start := time.Now().Add(-2 * time.Hour)
	key := start.UTC().Format("2006-01-02") + "/a.m4a"
	fbKey := strings.TrimSuffix(key, ".m4a") + ".aac"
	s := seedFinalized(t, dir, "a", "a_20260101T000000Z", start, key, 30)

	up := &fakeUploader{}
	m, rx, ef := newEFabricaManager(t, dir, up, nil)
	boom := errors.New("remux: ffmpeg exited 1")
	rx.setErrs(boom, boom, boom)
	m.Recover()
	m.settle()

	calls := ef.all()
	if len(calls) != 1 {
		t.Fatalf("POSTs = %d, want 1", len(calls))
	}
	c := calls[0]
	if c.doc.SourceName != "a.aac" || c.doc.ContentType != "audio/aac" || !bytes.Equal(c.body, up.object(fbKey).body) {
		t.Fatalf("document = %+v (%d bytes)", c.doc, len(c.body))
	}
	if got := m.session(s.SessionID); got.State != StateUploaded || got.Key != fbKey || got.EFabricaUploadedAt == nil {
		t.Fatalf("state %s key %q efabrica %v", got.State, got.Key, got.EFabricaUploadedAt)
	}
}

// TestEFabricaRawFallbackRetriesOnTheStoredKey: a failed POST after the raw
// fallback was stored must not send the next attempt back to the remux (which
// could store the recording a second time as .m4a): it retries the eFabrica
// step on the .aac object.
func TestEFabricaRawFallbackRetriesOnTheStoredKey(t *testing.T) {
	shortEFabrica(t, 10*time.Millisecond, 30)
	dir := t.TempDir()
	start := time.Now().Add(-2 * time.Hour)
	key := start.UTC().Format("2006-01-02") + "/a.m4a"
	fbKey := strings.TrimSuffix(key, ".m4a") + ".aac"
	s := seedFinalized(t, dir, "a", "a_20260101T000000Z", start, key, 30)

	up := &fakeUploader{}
	m, rx, ef := newEFabricaManager(t, dir, up, nil)
	boom := errors.New("remux: ffmpeg exited 1")
	rx.setErrs(boom, boom, boom)
	ef.setErrs(errors.New("HTTP 500: down"))
	m.Recover()
	m.settle()

	if ef.count() != 2 || up.count() != 1 || up.object(key) != nil {
		t.Fatalf("POSTs %d media puts %d .m4a stored %v, want 2/1/false", ef.count(), up.count(), up.object(key) != nil)
	}
	if rx.builds != 3 {
		t.Fatalf("remux builds = %d, want 3 (none after the fallback was stored)", rx.builds)
	}
	c := ef.all()[1]
	if c.doc.SourceName != "a.aac" || c.doc.ContentType != "audio/aac" || !bytes.Equal(c.body, up.object(fbKey).body) {
		t.Fatalf("retried document = %+v", c.doc)
	}
	if got := m.session(s.SessionID); got.State != StateUploaded || got.Key != fbKey {
		t.Fatalf("state %s key %q", got.State, got.Key)
	}
}

func TestEFabricaDiskLowAbandons(t *testing.T) {
	shortEFabrica(t, time.Hour, 30)
	dir := t.TempDir()
	start := time.Now().Add(-2 * time.Hour)
	key := start.UTC().Format("2006-01-02") + "/a.m4a"
	s := seedFinalized(t, dir, "a", "a_20260101T000000Z", start, key, 30)

	up := &fakeUploader{}
	m, _, ef := newEFabricaManager(t, dir, up, nil)
	ef.setErrs(errors.New("HTTP 503: unavailable"))
	release := make(chan struct{})
	ef.mu.Lock()
	ef.block = release
	ef.mu.Unlock()
	m.Recover()
	waitFor(t, 5*time.Second, "POST started", func() bool { return ef.count() == 1 })
	m.diskLow.Store(true)
	close(release)
	m.settle()

	got := m.session(s.SessionID)
	if ef.count() != 1 || got.State != StateUploaded || got.EFabricaETag == "" || got.EFabricaUploadedAt != nil {
		t.Fatalf("POSTs %d state %s efabrica %q/%v", ef.count(), got.State, got.EFabricaETag, got.EFabricaUploadedAt)
	}
	if _, err := os.Stat(s.FilePath()); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("capture should be removed to free the disk: %v", err)
	}
	if n := counterValue(t, m, "recorder_efabrica_uploads_total", map[string]string{"result": "abandoned"}); n != 1 {
		t.Fatalf("abandoned metric = %v", n)
	}
}

func TestEFabricaDoesNotHoldAnUploadSlot(t *testing.T) {
	dir := t.TempDir()
	start := time.Now().Add(-2 * time.Hour)
	day := start.UTC().Format("2006-01-02")
	a := seedFinalized(t, dir, "a", "a_20260101T000000Z", start, day+"/a.m4a", 30)
	b := seedFinalized(t, dir, "b", "b_20260101T000000Z", start, day+"/b.m4a", 30)

	up := &fakeUploader{}
	m, _, ef := newEFabricaManager(t, dir, up, func(c *config.Config) { c.UploadConcurrency = 1 })
	release := make(chan struct{})
	ef.mu.Lock()
	ef.block, ef.blockAt = release, 1
	ef.mu.Unlock()
	m.Recover()

	waitFor(t, 5*time.Second, "both recordings posted", func() bool { return ef.count() == 2 })
	first := ef.all()[0].doc.SourceName
	other := b
	if first == "b.m4a" {
		other = a
	}
	waitFor(t, 5*time.Second, "the other recording uploaded while the first POST hangs", func() bool {
		st, _ := m.sessionState(other.SessionID)
		return st == StateUploaded
	})
	close(release)
	m.settle()
	for _, s := range []*Session{a, b} {
		if st, _ := m.sessionState(s.SessionID); st != StateUploaded {
			t.Fatalf("%s: state %s", s.SessionID, st)
		}
	}
}

func TestEFabricaShutdownCountsNoAttempt(t *testing.T) {
	dir := t.TempDir()
	start := time.Now().Add(-2 * time.Hour)
	key := start.UTC().Format("2006-01-02") + "/a.m4a"
	s := seedFinalized(t, dir, "a", "a_20260101T000000Z", start, key, 30)

	up := &fakeUploader{}
	m, _, ef := newEFabricaManager(t, dir, up, nil)
	ef.mu.Lock()
	ef.block = make(chan struct{}) // never released: only the context ends it
	ef.mu.Unlock()
	m.Recover()
	waitFor(t, 5*time.Second, "POST started", func() bool { return ef.count() == 1 })
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	m.Shutdown(ctx)
	cancel()

	disk, err := loadSession(s.SidecarPath())
	if err != nil {
		t.Fatal(err)
	}
	if disk.State != StateFinalized || disk.EFabricaAttempts != 0 || disk.EFabricaError != "" {
		t.Fatalf("sidecar after shutdown: state %s attempts %d error %q", disk.State, disk.EFabricaAttempts, disk.EFabricaError)
	}
	if n := counterValue(t, m, "recorder_efabrica_uploads_total", map[string]string{"result": "failure"}); n != 0 {
		t.Fatalf("failure metric = %v, want 0", n)
	}
	if _, err := os.Stat(s.FilePath()); err != nil {
		t.Fatalf("capture must stay: %v", err)
	}
}

func TestEFabricaErrorsAreRedacted(t *testing.T) {
	shortEFabrica(t, time.Hour, 30)
	dir := t.TempDir()
	start := time.Now().Add(-2 * time.Hour)
	key := start.UTC().Format("2006-01-02") + "/a.m4a"
	s := seedFinalized(t, dir, "a", "a_20260101T000000Z", start, key, 30)

	up := &fakeUploader{}
	m, _, ef := newEFabricaManager(t, dir, up, nil)
	ef.setErrs(errors.New("post https://h/x?api_token=SECRET: connection reset"))
	m.Recover()
	waitFor(t, 5*time.Second, "failure recorded", func() bool {
		got := m.session(s.SessionID)
		return got.EFabricaAttempts == 1 && got.State == StateFinalized && got.LastError != ""
	})

	sidecar, err := os.ReadFile(s.SidecarPath())
	if err != nil {
		t.Fatal(err)
	}
	recs, _ := json.Marshal(m.Recordings())
	state, _ := json.Marshal(m.State())
	for name, data := range map[string][]byte{"sidecar": sidecar, "recordings": recs, "state": state} {
		if bytes.Contains(data, []byte("SECRET")) {
			t.Errorf("%s leaks the token:\n%s", name, data)
		}
		if !bytes.Contains(data, []byte("api_token=REDACTED")) {
			t.Errorf("%s does not carry the redacted error", name)
		}
	}
	got := m.session(s.SessionID)
	if !strings.HasPrefix(got.LastError, "efabrica: ") {
		t.Fatalf("lastError = %q, want the efabrica: prefix", got.LastError)
	}

	// The audio is in S3: the session is pending for eFabrica, not for S3.
	m.persist()
	if v := gaugeValue(t, m, "recorder_efabrica_pending"); v != 1 {
		t.Fatalf("efabrica_pending = %v, want 1", v)
	}
	if v := gaugeValue(t, m, "recorder_upload_oldest_pending_age_seconds"); v != 0 {
		t.Fatalf("upload_oldest_pending_age_seconds = %v, want 0 (not an S3 backlog)", v)
	}
	if v := gaugeValue(t, m, "recorder_uploads_pending"); v != 1 {
		t.Fatalf("uploads_pending = %v, want 1", v)
	}
	// The loop sleeps for the (hour-long) backoff: end it now.
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	m.Shutdown(ctx)
}

func TestEFabricaOffByDefault(t *testing.T) {
	dir := t.TempDir()
	start := time.Now().Add(-2 * time.Hour)
	key := start.UTC().Format("2006-01-02") + "/a.m4a"
	s := seedFinalized(t, dir, "a", "a_20260101T000000Z", start, key, 30)

	up := &fakeUploader{}
	m, _ := newRecoverManager(t, dir, up)
	m.Recover()
	m.settle()

	if st, _ := m.sessionState(s.SessionID); st != StateUploaded {
		t.Fatalf("state = %s", st)
	}
	sidecar, err := os.ReadFile(s.SidecarPath())
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(bytes.ToLower(sidecar), []byte("efabrica")) {
		t.Fatalf("sidecar has eFabrica fields although it is off:\n%s", sidecar)
	}
	recs := m.State().(map[string]any)["recordings"].(map[string]any)
	if recs["efabricaEnabled"] != false {
		t.Fatalf("efabricaEnabled = %v", recs["efabricaEnabled"])
	}
	if up.downloads != 0 {
		t.Fatalf("downloads = %d", up.downloads)
	}
}

// TestEFabricaDiskLowWakesAWaitingRetry: a loop waiting out a long eFabrica
// backoff wakes when the disk goes low and abandons the step at once, so the
// capture is freed (and new recordings can start) without waiting the backoff
// out — also past the key's not-before gate.
func TestEFabricaDiskLowWakesAWaitingRetry(t *testing.T) {
	shortEFabrica(t, time.Hour, 30)
	oldPoll := efabricaDiskPoll
	efabricaDiskPoll = 10 * time.Millisecond
	t.Cleanup(func() { efabricaDiskPoll = oldPoll })
	dir := t.TempDir()
	start := time.Now().Add(-2 * time.Hour)
	key := start.UTC().Format("2006-01-02") + "/a.m4a"
	s := seedFinalized(t, dir, "a", "a_20260101T000000Z", start, key, 30)

	up := &fakeUploader{}
	m, _, ef := newEFabricaManager(t, dir, up, nil)
	ef.setErrs(errors.New("HTTP 503: unavailable"))
	m.Recover()
	waitFor(t, 5*time.Second, "first failure recorded", func() bool {
		got := m.session(s.SessionID)
		return got.EFabricaAttempts == 1 && got.State == StateFinalized && got.NextUploadAt != nil
	})
	m.diskLow.Store(true)
	waitFor(t, 3*time.Second, "step abandoned on low disk", func() bool {
		return m.session(s.SessionID).State == StateUploaded
	})

	got := m.session(s.SessionID)
	if ef.count() != 1 || got.EFabricaETag == "" || got.EFabricaUploadedAt != nil {
		t.Fatalf("POSTs %d efabrica %q/%v", ef.count(), got.EFabricaETag, got.EFabricaUploadedAt)
	}
	// The state flips before the sidecar is fsynced and the file deleted
	// (completeGroup), so the removal is waited for, not read at once.
	waitFor(t, 3*time.Second, "capture removed to free the disk", func() bool {
		_, err := os.Stat(s.FilePath())
		return errors.Is(err, os.ErrNotExist)
	})
	if n := counterValue(t, m, "recorder_efabrica_uploads_total", map[string]string{"result": "abandoned"}); n != 1 {
		t.Fatalf("abandoned metric = %v", n)
	}
}

// TestEFabricaGatedMemberCountsAsWaiting: a part stored while the key's gate
// is active (a sibling failed the step earlier) gets no POST yet, but is
// marked as waiting for eFabrica, so it does not age the S3 signal.
func TestEFabricaGatedMemberCountsAsWaiting(t *testing.T) {
	shortEFabrica(t, time.Hour, 30)
	dir := t.TempDir()
	start := time.Now().Add(-2 * time.Hour)
	key := start.UTC().Format("2006-01-02") + "/a.m4a"
	s := seedFinalized(t, dir, "a", "a_20260101T000000Z", start, key, 30)

	up := &fakeUploader{}
	m, _, ef := newEFabricaManager(t, dir, up, nil)
	m.mu.Lock()
	m.efabNext[key] = time.Now().Add(time.Hour)
	m.mu.Unlock()
	m.Recover()
	waitFor(t, 5*time.Second, "stored and waiting for the gate", func() bool {
		got := m.session(s.SessionID)
		return got.State == StateFinalized && got.NextUploadAt != nil && up.object(key) != nil
	})

	got := m.session(s.SessionID)
	if ef.count() != 0 || got.EFabricaAttempts != 1 || got.EFabricaETag != "" || got.EFabricaError == "" {
		t.Fatalf("POSTs %d efabrica attempts %d etag %q error %q", ef.count(), got.EFabricaAttempts,
			got.EFabricaETag, got.EFabricaError)
	}
	disk, err := loadSession(s.SidecarPath())
	if err != nil || disk.EFabricaAttempts != 1 {
		t.Fatalf("persisted sidecar: %v attempts %d", err, disk.EFabricaAttempts)
	}
	m.persist()
	if v := gaugeValue(t, m, "recorder_efabrica_pending"); v != 1 {
		t.Fatalf("efabrica_pending = %v, want 1", v)
	}
	if v := gaugeValue(t, m, "recorder_upload_oldest_pending_age_seconds"); v != 0 {
		t.Fatalf("upload_oldest_pending_age_seconds = %v, want 0 (not an S3 backlog)", v)
	}
	if n := counterValue(t, m, "recorder_efabrica_uploads_total", map[string]string{"result": "failure"}); n != 0 {
		t.Fatalf("failure metric = %v, want 0 (no attempt was made)", n)
	}
}

// TestEFabricaReuploadRetriesTheStep: an uploaded session whose capture is
// still on disk and whose object is gone is uploaded again, and that upload's
// eFabrica step is retried like any other — UploadedAt from the first upload
// must not end it silently.
func TestEFabricaReuploadRetriesTheStep(t *testing.T) {
	shortEFabrica(t, 20*time.Millisecond, 30)
	dir := t.TempDir()
	start := time.Now().Add(-2 * time.Hour)
	key := start.UTC().Format("2006-01-02") + "/a.m4a"
	s := seedFinalized(t, dir, "a", "a_20260101T000000Z", start, key, 30)
	now := time.Now()
	s.State = StateUploaded
	s.UploadedAt = &now
	s.UploadETag = "etag-gone"
	if err := s.save(); err != nil {
		t.Fatal(err)
	}

	up := &fakeUploader{}
	m, _, ef := newEFabricaManager(t, dir, up, nil)
	ef.setErrs(errors.New("HTTP 503: unavailable"))
	m.Recover()
	m.settle()

	got := m.session(s.SessionID)
	if ef.count() != 2 || got.State != StateUploaded || got.EFabricaUploadedAt == nil || got.EFabricaError != "" {
		t.Fatalf("POSTs %d state %s efabrica %v/%q", ef.count(), got.State, got.EFabricaUploadedAt, got.EFabricaError)
	}
	if up.count() != 1 {
		t.Fatalf("media puts = %d, want 1", up.count())
	}
	if !bytes.Equal(ef.all()[1].body, up.object(key).body) {
		t.Fatal("the retried POST did not send the stored object")
	}
}
