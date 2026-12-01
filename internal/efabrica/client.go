// Package efabrica posts stored recordings to the eFabrica document API
// (VAT-1030): one multipart/form-data POST per stored object, authenticated by
// an api_token query parameter.
//
// The token is in the request URL, so nothing this package returns may carry
// the URL as is: transport errors are re-worded around the redacted URL, and
// every message and response excerpt is scrubbed of the token (raw and
// query-escaped) before it leaves.
package efabrica

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"net/url"
	"os"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/spectado/stream-recorder/internal/config"
	"github.com/spectado/stream-recorder/internal/recorder"
)

const (
	// responseHeaderTimeout bounds the wait for the server's answer once the
	// file is sent. The whole request is bounded by the caller's context.
	responseHeaderTimeout = 5 * time.Minute

	maxResponseRead    = 4 << 10 // bytes of a response body read at all
	maxResponseExcerpt = 512     // bytes of it returned or quoted in an error
)

// Client posts documents to one eFabrica endpoint.
type Client struct {
	endpoint string // full URL including api_token; never logged
	redacted string // recorder.RedactURL(endpoint)
	token    string // only for scrubbing
	http     *http.Client
	ua       string
}

// New builds a client for cfg.EFabricaURL with cfg.EFabricaToken. Errors never
// quote the URL or the token.
func New(cfg *config.Config, version string) (*Client, error) {
	if cfg.EFabricaURL == "" || cfg.EFabricaToken == "" {
		return nil, errors.New("EFABRICA_URL and EFABRICA_TOKEN must be set together")
	}
	u, err := url.Parse(cfg.EFabricaURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return nil, errors.New("EFABRICA_URL is not a valid URL")
	}
	q := u.Query()
	q.Set("api_token", cfg.EFabricaToken)
	u.RawQuery = q.Encode()
	endpoint := u.String()

	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.ResponseHeaderTimeout = responseHeaderTimeout
	return &Client{
		endpoint: endpoint,
		redacted: recorder.RedactURL(endpoint),
		token:    cfg.EFabricaToken,
		http: &http.Client{
			Transport: tr,
			// No Timeout: the caller's context is the deadline (it scales with
			// the file size). Redirects are never followed: the token is in the
			// URL and would travel to wherever the Location points.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		ua: "spectado-stream-recorder/" + version,
	}, nil
}

// Post sends d as one multipart POST and returns the (scrubbed, truncated)
// response body on any 2xx. A *recorder.PermanentError means the server
// refused this file (400, 413, 414, 415, 422); every other failure — 3xx,
// 401/403/404 (token or URL the operator can fix), 408, 429, 5xx, network
// errors, timeouts — is worth retrying.
func (c *Client) Post(ctx context.Context, d recorder.EFabricaDocument) (string, error) {
	st, err := os.Stat(d.Path)
	if err != nil || !st.Mode().IsRegular() || st.Size() == 0 {
		return "", &recorder.PermanentError{Err: errors.New("refusing to upload an empty file")}
	}
	size := st.Size()

	// Everything before and after the file part is built in memory, so the
	// body streams the file with an exact Content-Length: no pipe, no
	// goroutine, no chunked encoding.
	var head bytes.Buffer
	w := multipart.NewWriter(&head)
	for _, f := range [][2]string{
		{"title", d.Title},
		{"description", d.Description},
		{"source_name", d.SourceName},
		{"source_url", ""},
		{"start_at", ""},
		{"end_at", ""},
		{"account_id", ""},
	} {
		if err := w.WriteField(f[0], f[1]); err != nil {
			return "", fmt.Errorf("build eFabrica request: %w", err)
		}
	}
	h := make(textproto.MIMEHeader)
	h.Set("Content-Disposition", `form-data; name="file"; filename="`+quoteParam(d.FileName)+`"`)
	h.Set("Content-Type", oneLine(d.ContentType))
	if _, err := w.CreatePart(h); err != nil {
		return "", fmt.Errorf("build eFabrica request: %w", err)
	}
	headBytes := head.Bytes()
	trailer := "\r\n--" + w.Boundary() + "--\r\n"

	newBody := func() *body { return &body{path: d.Path, size: size, head: headBytes, trailer: trailer} }
	// The first body opens the file now, so a missing file fails before the
	// request. Bodies net/http asks for later (a replay, or a 307/308 it then
	// does not follow) open it on their first Read: one that is built but
	// never read holds no file descriptor.
	rc := newBody()
	if err := rc.open(); err != nil {
		return "", c.scrubErr(fmt.Errorf("open %s: %w", d.FileName, err))
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint, rc)
	if err != nil {
		_ = rc.Close()
		return "", errors.New("build eFabrica request: invalid endpoint")
	}
	req.ContentLength = int64(len(headBytes)) + size + int64(len(trailer))
	req.GetBody = func() (io.ReadCloser, error) { return newBody(), nil }
	req.Header.Set("Content-Type", w.FormDataContentType())
	req.Header.Set("User-Agent", c.ua)
	req.Header.Set("Accept", "application/json, */*")

	resp, err := c.http.Do(req)
	if err != nil {
		return "", c.scrubErr(err)
	}
	data, _ := io.ReadAll(io.LimitReader(resp.Body, maxResponseRead))
	_ = resp.Body.Close()
	// Scrubbed before it is cut: a token straddling the cut would otherwise
	// no longer match whole and leave its prefix behind.
	excerpt := truncate(strings.Join(strings.Fields(c.scrub(string(data))), " "), maxResponseExcerpt)

	code := resp.StatusCode
	switch {
	case code >= 200 && code < 300:
		return excerpt, nil
	case code >= 300 && code < 400:
		// The Location header is not quoted: it may carry the token.
		return "", fmt.Errorf("HTTP %d: EFABRICA_URL redirects; configure the final URL: %s", code, excerpt)
	case code == http.StatusBadRequest, code == http.StatusRequestEntityTooLarge, code == http.StatusRequestURITooLong,
		code == http.StatusUnsupportedMediaType, code == http.StatusUnprocessableEntity:
		return "", &recorder.PermanentError{Err: fmt.Errorf("HTTP %d: %s", code, excerpt)}
	default:
		return "", fmt.Errorf("HTTP %d: %s", code, excerpt)
	}
}

// body is the request body: the multipart head, the file and the trailer.
// The file is opened by open or, lazily, by the first Read; Close closes it if
// it was opened.
type body struct {
	path    string
	size    int64
	head    []byte
	trailer string

	r      io.Reader
	f      *os.File
	closed bool
}

func (b *body) open() error {
	f, err := os.Open(b.path)
	if err != nil {
		return err
	}
	b.f = f
	b.r = io.MultiReader(bytes.NewReader(b.head), io.LimitReader(f, b.size), strings.NewReader(b.trailer))
	return nil
}

func (b *body) Read(p []byte) (int, error) {
	if b.closed {
		return 0, os.ErrClosed
	}
	if b.r == nil {
		if err := b.open(); err != nil {
			return 0, err
		}
	}
	return b.r.Read(p)
}

func (b *body) Close() error {
	if b.closed {
		return nil
	}
	b.closed = true
	if b.f == nil {
		return nil
	}
	return b.f.Close()
}

// scrubbedError is a transport error re-worded without the token. Unwrap keeps
// errors.Is(err, context.Canceled) and friends working.
type scrubbedError struct {
	msg   string
	cause error
}

func (e *scrubbedError) Error() string { return e.msg }
func (e *scrubbedError) Unwrap() error { return e.cause }

// scrubErr re-words err without the URL (a *url.Error quotes it, token and
// all) and scrubs what is left.
func (c *Client) scrubErr(err error) error {
	cause := err
	msg := err.Error()
	var ue *url.Error
	if errors.As(err, &ue) {
		cause = ue.Err
		msg = fmt.Sprintf("post %s: %v", c.redacted, ue.Err)
	}
	return &scrubbedError{msg: c.scrub(msg), cause: cause}
}

// scrub removes the token (raw and query-escaped) and masks every URL.
func (c *Client) scrub(s string) string {
	if c.token != "" {
		s = strings.ReplaceAll(s, c.token, "REDACTED")
		if esc := url.QueryEscape(c.token); esc != c.token {
			s = strings.ReplaceAll(s, esc, "REDACTED")
		}
	}
	return recorder.RedactLine(s)
}

// quoteParam escapes a Content-Disposition parameter value and keeps it on
// one line.
func quoteParam(s string) string {
	return strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(oneLine(s))
}

// oneLine collapses CR/LF (and other whitespace runs) so a value cannot break
// out of its header line.
func oneLine(s string) string { return strings.Join(strings.Fields(s), " ") }

// truncate cuts s to at most n bytes without splitting a rune.
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	s = s[:n]
	for len(s) > 0 && !utf8.ValidString(s) {
		s = s[:len(s)-1]
	}
	return s
}
