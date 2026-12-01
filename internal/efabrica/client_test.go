package efabrica

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/spectado/stream-recorder/internal/config"
	"github.com/spectado/stream-recorder/internal/recorder"
)

const testToken = "t0k/en+S3CRET&x=1"

// captured is what the test server saw of one request.
type captured struct {
	method, path, token string
	contentLength       int64
	transferEncoding    []string
	userAgent           string
	bodyLen             int
	fields              map[string]string
	fieldOrder          []string
	file                []byte
	fileName, fileType  string
}

// recorderServer answers every request with status and body, recording it.
type recorderServer struct {
	mu    sync.Mutex
	reqs  []captured
	errs  []string
	srv   *httptest.Server
	reply func(w http.ResponseWriter, r *http.Request)
}

func newServer(t *testing.T, reply func(w http.ResponseWriter, r *http.Request)) *recorderServer {
	t.Helper()
	rs := &recorderServer{reply: reply}
	rs.srv = httptest.NewServer(http.HandlerFunc(rs.handle))
	t.Cleanup(rs.srv.Close)
	return rs
}

func (rs *recorderServer) handle(w http.ResponseWriter, r *http.Request) {
	c := captured{
		method: r.Method, path: r.URL.Path, token: r.URL.Query().Get("api_token"),
		contentLength: r.ContentLength, transferEncoding: r.TransferEncoding,
		userAgent: r.UserAgent(), fields: map[string]string{},
	}
	raw, err := io.ReadAll(r.Body)
	c.bodyLen = len(raw)
	if err == nil {
		r.Body = io.NopCloser(bytes.NewReader(raw))
		mr, merr := r.MultipartReader()
		if merr != nil {
			err = merr
		}
		for mr != nil {
			p, perr := mr.NextPart()
			if perr == io.EOF {
				break
			}
			if perr != nil {
				err = perr
				break
			}
			data, _ := io.ReadAll(p)
			if p.FormName() == "file" {
				c.file, c.fileName, c.fileType = data, p.FileName(), p.Header.Get("Content-Type")
				continue
			}
			c.fields[p.FormName()] = string(data)
			c.fieldOrder = append(c.fieldOrder, p.FormName())
		}
	}
	rs.mu.Lock()
	rs.reqs = append(rs.reqs, c)
	if err != nil {
		rs.errs = append(rs.errs, err.Error())
	}
	rs.mu.Unlock()
	rs.reply(w, r)
}

func (rs *recorderServer) requests() []captured {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	return append([]captured(nil), rs.reqs...)
}

func status(code int, body string) func(http.ResponseWriter, *http.Request) {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(code)
		_, _ = io.WriteString(w, body)
	}
}

func newClient(t *testing.T, endpoint string) *Client {
	t.Helper()
	c, err := New(&config.Config{EFabricaURL: endpoint, EFabricaToken: testToken}, "9.9.9")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return c
}

func writeFile(t *testing.T, data []byte) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "a.m4a")
	if err := os.WriteFile(p, data, 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func testDoc(t *testing.T, data []byte) recorder.EFabricaDocument {
	return recorder.EFabricaDocument{
		Path: writeFile(t, data), FileName: `match "x".m4a`, ContentType: "audio/mp4",
		Title: "2026-09-02 cs Sparta Praha x Slavia Praha", Description: "Match: Sparta Praha x Slavia Praha\nCommentator: Jan Novák",
		SourceName: "match-x.m4a",
	}
}

func audioBytes(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i * 7)
	}
	return b
}

func TestPostSendsTheDocument(t *testing.T) {
	rs := newServer(t, status(201, `{"id": 42}`))
	c := newClient(t, rs.srv.URL+"/api/v1/documents/")
	data := audioBytes(100_000)
	d := testDoc(t, data)

	resp, err := c.Post(context.Background(), d)
	if err != nil {
		t.Fatalf("Post: %v", err)
	}
	if resp != `{"id": 42}` {
		t.Fatalf("response = %q", resp)
	}
	reqs := rs.requests()
	if len(reqs) != 1 || len(rs.errs) != 0 {
		t.Fatalf("requests = %d, parse errors = %v", len(reqs), rs.errs)
	}
	r := reqs[0]
	if r.method != http.MethodPost || r.path != "/api/v1/documents/" || r.token != testToken {
		t.Fatalf("request = %s %s token %q", r.method, r.path, r.token)
	}
	wantOrder := []string{"title", "description", "source_name", "source_url", "start_at", "end_at", "account_id"}
	if strings.Join(r.fieldOrder, ",") != strings.Join(wantOrder, ",") {
		t.Fatalf("fields = %v, want %v", r.fieldOrder, wantOrder)
	}
	if r.fields["title"] != d.Title || r.fields["description"] != d.Description || r.fields["source_name"] != d.SourceName {
		t.Fatalf("text fields = %v", r.fields)
	}
	for _, k := range wantOrder[3:] {
		if v, ok := r.fields[k]; !ok || v != "" {
			t.Fatalf("field %s = %q (present %v), want present and empty", k, v, ok)
		}
	}
	if !bytes.Equal(r.file, data) || r.fileName != d.FileName || r.fileType != "audio/mp4" {
		t.Fatalf("file part: %d bytes (want %d) name %q type %q", len(r.file), len(data), r.fileName, r.fileType)
	}
	if r.contentLength <= 0 || r.contentLength != int64(r.bodyLen) || len(r.transferEncoding) != 0 {
		t.Fatalf("Content-Length %d, body %d bytes, Transfer-Encoding %v: want an exact length, not chunked",
			r.contentLength, r.bodyLen, r.transferEncoding)
	}
	if r.userAgent != "spectado-stream-recorder/9.9.9" {
		t.Fatalf("User-Agent = %q", r.userAgent)
	}
}

func TestPostClassifiesStatus(t *testing.T) {
	var code int
	var mu sync.Mutex
	rs := newServer(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		c := code
		mu.Unlock()
		if c >= 300 && c < 400 {
			w.Header().Set("Location", "/elsewhere")
		}
		w.WriteHeader(c)
	})
	c := newClient(t, rs.srv.URL+"/api/v1/documents/")
	d := testDoc(t, audioBytes(10))
	post := func(c2 int) error {
		mu.Lock()
		code = c2
		mu.Unlock()
		_, err := c.Post(context.Background(), d)
		return err
	}
	for _, ok := range []int{200, 201, 204} {
		if err := post(ok); err != nil {
			t.Errorf("HTTP %d: %v, want success", ok, err)
		}
	}
	for _, p := range []int{400, 413, 414, 415, 422} {
		var perm *recorder.PermanentError
		if err := post(p); !errors.As(err, &perm) || !strings.Contains(err.Error(), strconv.Itoa(p)) {
			t.Errorf("HTTP %d: %v, want a permanent error naming the status", p, err)
		}
	}
	for _, r := range []int{301, 401, 403, 404, 405, 408, 429, 500, 503} {
		var perm *recorder.PermanentError
		err := post(r)
		if err == nil || errors.As(err, &perm) || !strings.Contains(err.Error(), strconv.Itoa(r)) {
			t.Errorf("HTTP %d: %v, want a retryable error naming the status", r, err)
		}
	}
}

func TestPostDoesNotFollowRedirects(t *testing.T) {
	// 307/308 keep the method and body: net/http builds the next body from
	// GetBody before CheckRedirect refuses it.
	for _, code := range []int{http.StatusFound, http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		t.Run(strconv.Itoa(code), func(t *testing.T) {
			second := newServer(t, status(200, "ok"))
			first := newServer(t, func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, second.srv.URL+"/api/v1/documents/?"+r.URL.RawQuery, code)
			})
			c := newClient(t, first.srv.URL+"/api/v1/documents/")
			_, err := c.Post(context.Background(), testDoc(t, audioBytes(10)))
			if err == nil || !strings.Contains(err.Error(), "redirects") {
				t.Fatalf("err = %v, want the redirect reported", err)
			}
			var perm *recorder.PermanentError
			if errors.As(err, &perm) {
				t.Fatalf("a redirect must be retried, got a permanent error: %v", err)
			}
			if n := len(second.requests()); n != 0 {
				t.Fatalf("the redirect target got %d requests: the token would have travelled with it", n)
			}
			if strings.Contains(err.Error(), testToken) || strings.Contains(err.Error(), url.QueryEscape(testToken)) {
				t.Fatalf("error leaks the token: %v", err)
			}
		})
	}
}

// TestBodyOpensTheFileLazily: a body net/http builds from GetBody and never
// reads (a 307/308 that is not followed) holds no file descriptor; read, it
// streams head, file and trailer.
func TestBodyOpensTheFileLazily(t *testing.T) {
	data := audioBytes(100)
	b := &body{path: writeFile(t, data), size: int64(len(data)), head: []byte("head"), trailer: "tail"}
	if b.f != nil {
		t.Fatal("the file is open before the first Read")
	}
	got, err := io.ReadAll(b)
	if err != nil {
		t.Fatal(err)
	}
	if want := append(append([]byte("head"), data...), "tail"...); !bytes.Equal(got, want) {
		t.Fatalf("body = %d bytes, want %d", len(got), len(want))
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}

	unread := &body{path: filepath.Join(t.TempDir(), "gone.m4a")}
	if err := unread.Close(); err != nil || unread.f != nil {
		t.Fatalf("closing an unread body: %v (file %v)", err, unread.f)
	}
}

func TestPostScrubsTheToken(t *testing.T) {
	assertClean := func(t *testing.T, err error) {
		t.Helper()
		if err == nil {
			t.Fatal("want an error")
		}
		msg := err.Error()
		for _, secret := range []string{testToken, url.QueryEscape(testToken), "S3CRET"} {
			if strings.Contains(msg, secret) {
				t.Fatalf("error leaks %q: %s", secret, msg)
			}
		}
		if !strings.Contains(msg, "REDACTED") {
			t.Fatalf("error = %s, want REDACTED in place of the token", msg)
		}
	}
	t.Run("dial error", func(t *testing.T) {
		srv := httptest.NewServer(http.NotFoundHandler())
		endpoint := srv.URL + "/api/v1/documents/"
		srv.Close()
		_, err := newClient(t, endpoint).Post(context.Background(), testDoc(t, audioBytes(10)))
		assertClean(t, err)
	})
	t.Run("echoing 500", func(t *testing.T) {
		rs := newServer(t, func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(500)
			_, _ = io.WriteString(w, "bad token "+testToken+" in "+r.URL.String()+" ("+url.QueryEscape(testToken)+")")
		})
		_, err := newClient(t, rs.srv.URL+"/api/v1/documents/").Post(context.Background(), testDoc(t, audioBytes(10)))
		assertClean(t, err)
	})
	t.Run("token across the excerpt cut", func(t *testing.T) {
		// The token starts at byte 500 of the body and the excerpt is cut at
		// 512: scrubbing after the cut would leave "t0k/en+S3CRE" behind.
		rs := newServer(t, status(500, strings.Repeat("x", 500)+testToken))
		_, err := newClient(t, rs.srv.URL+"/").Post(context.Background(), testDoc(t, audioBytes(10)))
		if err == nil {
			t.Fatal("want an error")
		}
		for _, prefix := range []string{"t0k/en", "S3CRE", url.QueryEscape("t0k/en")} {
			if strings.Contains(err.Error(), prefix) {
				t.Fatalf("error leaks the token prefix %q: %s", prefix, err)
			}
		}
	})
}

func TestPostTruncatesTheResponse(t *testing.T) {
	rs := newServer(t, status(200, strings.Repeat("x", 10<<10)))
	resp, err := newClient(t, rs.srv.URL+"/").Post(context.Background(), testDoc(t, audioBytes(10)))
	if err != nil {
		t.Fatal(err)
	}
	if len(resp) == 0 || len(resp) > 512 {
		t.Fatalf("response excerpt = %d bytes, want 1..512", len(resp))
	}
}

func TestPostRefusesAnEmptyFile(t *testing.T) {
	rs := newServer(t, status(200, "ok"))
	c := newClient(t, rs.srv.URL+"/")
	for name, path := range map[string]string{
		"empty":   writeFile(t, nil),
		"missing": filepath.Join(t.TempDir(), "gone.m4a"),
	} {
		d := testDoc(t, audioBytes(1))
		d.Path = path
		var perm *recorder.PermanentError
		if _, err := c.Post(context.Background(), d); !errors.As(err, &perm) {
			t.Errorf("%s file: err = %v, want a permanent error", name, err)
		}
	}
	if n := len(rs.requests()); n != 0 {
		t.Fatalf("server got %d requests, want none", n)
	}
}

func TestPostHonoursContext(t *testing.T) {
	release := make(chan struct{})
	rs := newServer(t, func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	})
	t.Cleanup(func() { close(release) })
	c := newClient(t, rs.srv.URL+"/")
	ctx, cancel := context.WithCancel(context.Background())
	go func() {
		// Cancel once the request is in the handler.
		for len(rs.requests()) == 0 {
			time.Sleep(5 * time.Millisecond)
		}
		cancel()
	}()
	_, err := c.Post(ctx, testDoc(t, audioBytes(10)))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	if strings.Contains(err.Error(), "S3CRET") {
		t.Fatalf("error leaks the token: %v", err)
	}
}

func TestNewRejectsABadURL(t *testing.T) {
	for _, bad := range []string{"ftp://secret-host.example/x", "://secret-host.example", "https://"} {
		_, err := New(&config.Config{EFabricaURL: bad, EFabricaToken: testToken}, "v")
		if err == nil {
			t.Errorf("New(%q) succeeded", bad)
			continue
		}
		if strings.Contains(err.Error(), "secret-host") || strings.Contains(err.Error(), "S3CRET") {
			t.Errorf("New(%q) error quotes the value: %v", bad, err)
		}
	}
	if _, err := New(&config.Config{EFabricaURL: "https://h/x"}, "v"); err == nil {
		t.Error("New without a token succeeded")
	}
}
