package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"slices"
	"strings"
	"syscall"
	"testing"

	"github.com/google/go-containerregistry/pkg/authn"
	"github.com/google/go-containerregistry/pkg/name"
	v1 "github.com/google/go-containerregistry/pkg/v1"
	"github.com/google/go-containerregistry/pkg/v1/remote"
	ggcr_transport "github.com/google/go-containerregistry/pkg/v1/remote/transport"
	"github.com/google/go-containerregistry/pkg/v1/types"
	"pgregory.net/rapid"

	"github.com/greatliontech/ocifs/internal/oci"
)

const errTestTimeout Error = "i/o timeout"
const errBenignQuotedPort Error = `dial failed after "10s" on port ":443"`

type fakeTimeoutNetError struct{}

func (fakeTimeoutNetError) Error() string   { return string(errTestTimeout) }
func (fakeTimeoutNetError) Timeout() bool   { return true }
func (fakeTimeoutNetError) Temporary() bool { return true }

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return fn(req)
}

type errReadCloser struct {
	err error
}

func (e errReadCloser) Read([]byte) (int, error) { return 0, e.err }
func (e errReadCloser) Close() error             { return nil }

func TestRegistryErrorSemanticsAndWrapping(t *testing.T) {
	var nilRE *RegistryError
	if nilRE.Unwrap() != nil {
		t.Fatalf("nil RegistryError.Unwrap() = %v, want nil", nilRE.Unwrap())
	}
	if nilRE.Is(ErrRegistry) || nilRE.Is(ErrNotFound) {
		t.Fatal("nil RegistryError matched ErrRegistry or ErrNotFound")
	}
	if got := nilRE.Error(); got != string(ErrRegistry) {
		t.Fatalf("nil RegistryError.Error() = %q, want %q", got, ErrRegistry)
	}

	// Deterministic Error() formatting from typed fields only.
	re := &RegistryError{
		Method:     "GET",
		URL:        "https://user:xxxxx@ghcr.io/v2/org/repo/manifests/v1",
		StatusCode: http.StatusNotFound,
		Codes:      []string{"MANIFEST_UNKNOWN"},
	}
	const wantFormatted = "ocifs: registry GET https://user:xxxxx@ghcr.io/v2/org/repo/manifests/v1: HTTP 404 Not Found (MANIFEST_UNKNOWN)"
	if got := re.Error(); got != wantFormatted {
		t.Fatalf("RegistryError.Error() = %q, want %q", got, wantFormatted)
	}
	if got := (&RegistryError{}).Error(); got != string(ErrRegistry) {
		t.Fatalf("empty RegistryError.Error() = %q, want %q", got, ErrRegistry)
	}

	// Discrete matrix for ErrRegistry and ErrNotFound matching.
	for _, tc := range []struct {
		name         string
		status       int
		codes        []string
		wantNotFound bool
	}{
		{name: "http-404", status: http.StatusNotFound, wantNotFound: true},
		{name: "manifest-unknown-400", status: http.StatusBadRequest, codes: []string{"MANIFEST_UNKNOWN"}, wantNotFound: true},
		{name: "name-unknown-400", status: http.StatusBadRequest, codes: []string{"NAME_UNKNOWN"}, wantNotFound: true},
		{name: "blob-unknown-400", status: http.StatusBadRequest, codes: []string{"BLOB_UNKNOWN"}, wantNotFound: true},
		{name: "unauthorized-401", status: http.StatusUnauthorized, codes: []string{"UNAUTHORIZED"}, wantNotFound: false},
		{name: "denied-403", status: http.StatusForbidden, codes: []string{"DENIED"}, wantNotFound: false},
		{name: "server-500", status: http.StatusInternalServerError, wantNotFound: false},
	} {
		cand := &RegistryError{StatusCode: tc.status, Codes: tc.codes}
		if !errors.Is(cand, ErrRegistry) {
			t.Fatalf("%s: did not match ErrRegistry", tc.name)
		}
		if got := errors.Is(cand, ErrNotFound); got != tc.wantNotFound {
			t.Fatalf("%s: Is(ErrNotFound) = %v, want %v", tc.name, got, tc.wantNotFound)
		}
	}

	// Bare nil, bare context errors, and already-wrapped RegistryError stay untouched.
	// Bare io.EOF on a whole-operation registry call wraps into *RegistryError,
	// whereas WrapRegistryReadCloser preserves exact io.EOF at normal stream end.
	if WrapRegistryError(nil) != nil {
		t.Fatal("WrapRegistryError(nil) != nil")
	}
	wBareEOF := WrapRegistryError(io.EOF)
	var eofRE *RegistryError
	if !errors.As(wBareEOF, &eofRE) || !errors.Is(wBareEOF, ErrRegistry) || !errors.Is(wBareEOF, io.EOF) {
		t.Fatalf("WrapRegistryError(io.EOF) = %T (%v), want *RegistryError wrapping io.EOF", wBareEOF, wBareEOF)
	}
	if WrapRegistryError(context.Canceled) != context.Canceled {
		t.Fatal("WrapRegistryError(context.Canceled) mutated bare context.Canceled")
	}
	if WrapRegistryError(context.DeadlineExceeded) != context.DeadlineExceeded {
		t.Fatal("WrapRegistryError(context.DeadlineExceeded) mutated bare context.DeadlineExceeded")
	}
	if WrapRegistryError(re) != re {
		t.Fatal("WrapRegistryError re-wrapped an existing *RegistryError")
	}
	if WrapRegistryReadCloser(nil) != nil {
		t.Fatal("WrapRegistryReadCloser(nil) != nil")
	}

	// Normal end-of-stream on WrapRegistryReadCloser returns exact io.EOF,
	// while mid-stream *url.Error{Err: io.EOF} or io.ErrUnexpectedEOF wraps into *RegistryError.
	okStream := WrapRegistryReadCloser(io.NopCloser(strings.NewReader("stream-ok")))
	streamBuf := make([]byte, 32)
	var readBytes []byte
	for {
		n, rerr := okStream.Read(streamBuf)
		readBytes = append(readBytes, streamBuf[:n]...)
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			t.Fatalf("WrapRegistryReadCloser normal stream Read error = %T (%v), want exact io.EOF", rerr, rerr)
		}
	}
	if string(readBytes) != "stream-ok" {
		t.Fatalf("WrapRegistryReadCloser read %q, want %q", readBytes, "stream-ok")
	}
	if cerr := okStream.Close(); cerr != nil {
		t.Fatalf("WrapRegistryReadCloser normal Close() = %v, want nil", cerr)
	}

	for _, abnErr := range []error{
		io.ErrUnexpectedEOF,
		&url.Error{Op: "Get", URL: "https://bob:stream-eof-secret@reg.example.com/v2/blobs/1", Err: io.EOF},
	} {
		badStream := WrapRegistryReadCloser(errReadCloser{err: abnErr})
		_, rerr := badStream.Read(streamBuf)
		var streamRE *RegistryError
		if !errors.As(rerr, &streamRE) || !errors.Is(rerr, ErrRegistry) {
			t.Fatalf("WrapRegistryReadCloser abnormal Read(%T) = %T (%v), want *RegistryError", abnErr, rerr, rerr)
		}
		var streamLeakedUE *url.Error
		if errors.As(rerr, &streamLeakedUE) || strings.Contains(rerr.Error(), "stream-eof-secret") {
			t.Fatalf("WrapRegistryReadCloser leaked url.Error or secret: %v", rerr)
		}
	}

	// *ggcr_transport.Error conversion drops raw request headers, body/detail,
	// invalid diagnostic codes, URL password, and *ggcr_transport.Error itself.
	reqURL, err := url.Parse("https://alice:super-secret-pass@reg.example.com/v2/team/app/manifests/v1")
	if err != nil {
		t.Fatal(err)
	}
	httpReq := &http.Request{
		Method: http.MethodGet,
		URL:    reqURL,
		Header: http.Header{"Authorization": []string{"Bearer ultra-secret-header"}},
	}
	ggcrErr := &ggcr_transport.Error{
		StatusCode: http.StatusUnauthorized,
		Request:    httpReq,
		Errors: []ggcr_transport.Diagnostic{
			{Code: "UNAUTHORIZED", Message: "secret-server-message", Detail: "secret-server-detail"},
			{Code: "bad-lower-code", Message: "ignored"},
			{Code: ggcr_transport.ErrorCode(strings.Repeat("A", 65)), Message: "too-long"},
		},
	}
	wrappedTE := WrapRegistryError(ggcrErr)
	var gotRE *RegistryError
	if !errors.As(wrappedTE, &gotRE) || !errors.Is(wrappedTE, ErrRegistry) {
		t.Fatalf("wrapped transport.Error = %T (%v), want *RegistryError", wrappedTE, wrappedTE)
	}
	var leakedTE *ggcr_transport.Error
	if errors.As(wrappedTE, &leakedTE) || gotRE.Unwrap() != nil {
		t.Fatalf("wrapped transport.Error retained upstream transport.Error: unwrap=%v", gotRE.Unwrap())
	}
	if gotRE.Method != "GET" || gotRE.StatusCode != http.StatusUnauthorized {
		t.Fatalf("gotRE Method/StatusCode = %q/%d, want GET/401", gotRE.Method, gotRE.StatusCode)
	}
	if gotRE.URL != "https://alice:xxxxx@reg.example.com/v2/team/app/manifests/v1" {
		t.Fatalf("gotRE.URL = %q, want redacted URL", gotRE.URL)
	}
	if !slices.Equal(gotRE.Codes, []string{"UNAUTHORIZED"}) {
		t.Fatalf("gotRE.Codes = %v, want [UNAUTHORIZED]", gotRE.Codes)
	}
	for _, secret := range []string{"super-secret-pass", "ultra-secret-header", "secret-server-message", "secret-server-detail"} {
		if strings.Contains(wrappedTE.Error(), secret) {
			t.Fatalf("wrapped transport.Error leaked %q in %q", secret, wrappedTE.Error())
		}
	}

	// *url.Error redacts parseable HTTP/HTTPS URLs, omits unparseable/non-HTTP URLs,
	// drops *url.Error from Unwrap(), and preserves context and net.Error causes.
	opErr := &net.OpError{Op: "dial", Net: "tcp", Err: fakeTimeoutNetError{}}
	uErr := &url.Error{
		Op:  "Get",
		URL: "https://bob:url-secret-pw@reg.example.com/v2/",
		Err: opErr,
	}
	wrappedURL := WrapRegistryError(uErr)
	if !errors.As(wrappedURL, &gotRE) || !errors.Is(wrappedURL, ErrRegistry) {
		t.Fatalf("wrapped url.Error = %v, want *RegistryError", wrappedURL)
	}
	var leakedUE *url.Error
	if errors.As(wrappedURL, &leakedUE) {
		t.Fatal("wrapped url.Error retained *url.Error in chain")
	}
	var netErr net.Error
	if !errors.As(wrappedURL, &netErr) || !netErr.Timeout() {
		t.Fatalf("wrapped url.Error lost net.Error timeout cause: %v", wrappedURL)
	}
	if gotRE.Method != "GET" || gotRE.URL != "https://bob:xxxxx@reg.example.com/v2/" {
		t.Fatalf("gotRE Method/URL = %q / %q", gotRE.Method, gotRE.URL)
	}
	if strings.Contains(wrappedURL.Error(), "url-secret-pw") {
		t.Fatalf("wrapped url.Error leaked password: %q", wrappedURL.Error())
	}

	// *url.Error wrapping io.EOF (premature TCP close) wraps into *RegistryError
	// with redacted URL, matching both ErrRegistry and io.EOF without retaining *url.Error.
	eofURLErr := &url.Error{
		Op:  "Get",
		URL: "https://user:secret-eof-pw@reg.example/v2/",
		Err: io.EOF,
	}
	wrappedEOFURL := WrapRegistryError(eofURLErr)
	if !errors.As(wrappedEOFURL, &gotRE) || !errors.Is(wrappedEOFURL, ErrRegistry) || !errors.Is(wrappedEOFURL, io.EOF) {
		t.Fatalf("wrappedEOFURL = %T (%v), want *RegistryError matching ErrRegistry and io.EOF", wrappedEOFURL, wrappedEOFURL)
	}
	if errors.As(wrappedEOFURL, &leakedUE) {
		t.Fatal("wrappedEOFURL retained *url.Error in Unwrap chain")
	}
	if gotRE.Method != "GET" || gotRE.URL != "https://user:xxxxx@reg.example/v2/" {
		t.Fatalf("wrappedEOFURL Method/URL = %q / %q", gotRE.Method, gotRE.URL)
	}
	if strings.Contains(wrappedEOFURL.Error(), "secret-eof-pw") {
		t.Fatalf("wrappedEOFURL leaked password: %q", wrappedEOFURL.Error())
	}

	// Context deadline inside *url.Error preserves errors.Is(..., context.DeadlineExceeded)
	// while omitting unparseable raw URL strings.
	badURLErr := &url.Error{
		Op:  "Head",
		URL: "https://bob:unparseable-secret@reg.example.com:notaport/v2/",
		Err: context.DeadlineExceeded,
	}
	wrappedBadURL := WrapRegistryError(badURLErr)
	if !errors.As(wrappedBadURL, &gotRE) || !errors.Is(wrappedBadURL, ErrRegistry) || !errors.Is(wrappedBadURL, context.DeadlineExceeded) {
		t.Fatalf("wrappedBadURL = %v, want *RegistryError + context.DeadlineExceeded", wrappedBadURL)
	}
	if gotRE.URL != "" || strings.Contains(wrappedBadURL.Error(), "unparseable-secret") {
		t.Fatalf("unparseable URL was not omitted: URL=%q err=%q", gotRE.URL, wrappedBadURL.Error())
	}

	// go-containerregistry leaf auth and pagination errors truncate raw trailing dumps.
	for _, rawLeaf := range []string{
		"no token in bearer response:\n{\"raw_body\":\"secret-bearer-dump\"}",
		"malformed www-authenticate, missing realm: map[token:secret-challenge-dump]",
		"failed to parse link header: missing '<' in: https://u:secret-link-a@reg.io/v2/",
		"failed to parse link header: missing '>' in: <https://u:secret-link-b@reg.io/v2/",
	} {
		wLeaf := WrapRegistryError(errors.New(rawLeaf))
		if !errors.As(wLeaf, &gotRE) || !errors.Is(wLeaf, ErrRegistry) {
			t.Fatalf("leaf %q did not wrap as *RegistryError: %v", rawLeaf, wLeaf)
		}
		if strings.Contains(wLeaf.Error(), "secret-") {
			t.Fatalf("leaf %q leaked trailing secret dump in %q", rawLeaf, wLeaf.Error())
		}
	}
}

func TestWrapRegistryErrorTokenRedirectForeignLayerAndMultierrs(t *testing.T) {
	// 1. Token-server 302 redirect with user:secret@... (both unit and end-to-end via ggcr_transport).
	for _, tc := range []struct {
		name    string
		err     error
		secret  string
		wantSub string
	}{
		{
			name:    "https-private-redirect-leaf",
			err:     errors.New(`refusing token-server redirect to "https://alice:secret-redir-1@127.0.0.1/token": realm host "127.0.0.1" is a private or link-local address`),
			secret:  "secret-redir-1",
			wantSub: `"https://alice:xxxxx@127.0.0.1/token"`,
		},
		{
			name:    "non-http-scheme-redirect",
			err:     &url.Error{Op: "Get", URL: "ftp://alice:secret-redir-2@evil.example.com/token", Err: errors.New(`refusing token-server redirect to "ftp://alice:secret-redir-2@evil.example.com/token": realm scheme "ftp" not allowed`)},
			secret:  "secret-redir-2",
			wantSub: `"<redacted>"`,
		},
		{
			name:    "unparseable-redirect-url",
			err:     errors.New(`refusing token-server redirect to "https://alice:secret-redir-3@host:badport/token": parsing realm "https://alice:secret-redir-3@host:badport/token": invalid port`),
			secret:  "secret-redir-3",
			wantSub: `"<redacted>"`,
		},
	} {
		w := WrapRegistryError(tc.err)
		var re *RegistryError
		if !errors.As(w, &re) || !errors.Is(w, ErrRegistry) {
			t.Fatalf("%s: WrapRegistryError = %v, want *RegistryError", tc.name, w)
		}
		if !strings.Contains(w.Error(), tc.wantSub) {
			t.Fatalf("%s: wrapped error %q missing expected %q", tc.name, w.Error(), tc.wantSub)
		}
		for cur := w; cur != nil; cur = errors.Unwrap(cur) {
			if strings.Contains(cur.Error(), tc.secret) {
				t.Fatalf("%s: leaked %q in chain node %q", tc.name, tc.secret, cur.Error())
			}
		}
	}

	// End-to-end 302 token-server redirect through go-containerregistry's bearer handshake.
	reg, err := name.NewRegistry("reg.example.com")
	if err != nil {
		t.Fatal(err)
	}
	redirRT := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		switch req.URL.Host {
		case "reg.example.com":
			h := make(http.Header)
			h.Set("WWW-Authenticate", `Bearer realm="https://auth.example.com/token",service="reg.example.com"`)
			return &http.Response{
				StatusCode: http.StatusUnauthorized,
				Status:     "401 Unauthorized",
				Header:     h,
				Body:       io.NopCloser(strings.NewReader("")),
				Request:    req,
			}, nil
		case "auth.example.com":
			h := make(http.Header)
			h.Set("Location", "https://tokenuser:e2e-token-redir-secret@127.0.0.1:8443/oauth/token")
			return &http.Response{
				StatusCode: http.StatusFound,
				Status:     "302 Found",
				Header:     h,
				Body:       io.NopCloser(strings.NewReader("")),
				Request:    req,
			}, nil
		default:
			return nil, fmt.Errorf("unexpected host %s", req.URL.Host)
		}
	})
	_, rawRedirErr := ggcr_transport.NewWithContext(context.Background(), reg, authn.Anonymous, redirRT, []string{"repository:team/app:pull"})
	if rawRedirErr == nil {
		t.Fatal("expected token redirect error from ggcr_transport.NewWithContext")
	}
	wrappedRedir := WrapRegistryError(rawRedirErr)
	var redirRE *RegistryError
	if !errors.As(wrappedRedir, &redirRE) || !errors.Is(wrappedRedir, ErrRegistry) {
		t.Fatalf("wrappedRedir = %v, want *RegistryError", wrappedRedir)
	}
	if !strings.Contains(wrappedRedir.Error(), "https://tokenuser:xxxxx@127.0.0.1:8443/oauth/token") {
		t.Fatalf("wrappedRedir = %q, want redacted redirect URL", wrappedRedir.Error())
	}
	for cur := wrappedRedir; cur != nil; cur = errors.Unwrap(cur) {
		if strings.Contains(cur.Error(), "e2e-token-redir-secret") {
			t.Fatalf("end-to-end token redirect leaked password in %q", cur.Error())
		}
	}

	// 2. Foreign-layer HTTP status failure (404 and 500 with user:secret@... and custom status prose),
	//    tested end-to-end through remote.Image -> Layer.Compressed().
	layerBytes := []byte("foreign-layer-payload")
	layerSum := sha256.Sum256(layerBytes)
	layerHash := v1.Hash{Algorithm: "sha256", Hex: hex.EncodeToString(layerSum[:])}
	cfgBytes := []byte(`{"architecture":"amd64","os":"linux","rootfs":{"type":"layers","diff_ids":["` + layerHash.String() + `"]}}`)
	cfgSum := sha256.Sum256(cfgBytes)
	cfgHash := v1.Hash{Algorithm: "sha256", Hex: hex.EncodeToString(cfgSum[:])}

	for _, tc := range []struct {
		name         string
		statusCode   int
		statusHeader string
		secret       string
		wantNotFound bool
		wantText     string
	}{
		{
			name:         "foreign-404",
			statusCode:   http.StatusNotFound,
			statusHeader: "404 SecretCDNNotFoundReason",
			secret:       "foreign-pass-404",
			wantNotFound: true,
			wantText:     "ocifs: registry GET https://cdnuser:xxxxx@cdn.example.com/blobs/layer1: HTTP 404 Not Found",
		},
		{
			name:         "foreign-500",
			statusCode:   http.StatusInternalServerError,
			statusHeader: "500 SecretCDNInternalExplosion",
			secret:       "foreign-pass-500",
			wantNotFound: false,
			wantText:     "ocifs: registry GET https://cdnuser:xxxxx@cdn.example.com/blobs/layer1: HTTP 500 Internal Server Error",
		},
	} {
		man := v1.Manifest{
			SchemaVersion: 2,
			MediaType:     types.OCIManifestSchema1,
			Config:        v1.Descriptor{MediaType: types.OCIConfigJSON, Size: int64(len(cfgBytes)), Digest: cfgHash},
			Layers: []v1.Descriptor{{
				MediaType: types.DockerForeignLayer,
				Size:      int64(len(layerBytes)),
				Digest:    layerHash,
				URLs:      []string{"https://cdnuser:" + tc.secret + "@cdn.example.com/blobs/layer1"},
			}},
		}
		manRaw, err := json.Marshal(man)
		if err != nil {
			t.Fatal(err)
		}
		manSum := sha256.Sum256(manRaw)
		manHash := v1.Hash{Algorithm: "sha256", Hex: hex.EncodeToString(manSum[:])}

		foreignRT := roundTripFunc(func(req *http.Request) (*http.Response, error) {
			switch req.URL.Host {
			case "reg.example.com":
				switch req.URL.Path {
				case "/v2/":
					return &http.Response{StatusCode: http.StatusOK, Status: "200 OK", Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
				case "/v2/team/foreign/manifests/" + manHash.String():
					h := make(http.Header)
					h.Set("Content-Type", string(types.OCIManifestSchema1))
					return &http.Response{StatusCode: http.StatusOK, Status: "200 OK", Header: h, Body: io.NopCloser(bytes.NewReader(manRaw)), Request: req}, nil
				default:
					return &http.Response{StatusCode: http.StatusNotFound, Status: "404 Not Found", Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
				}
			case "cdn.example.com":
				return &http.Response{
					StatusCode: tc.statusCode,
					Status:     tc.statusHeader,
					Body:       io.NopCloser(strings.NewReader("secret-cdn-body")),
					Request:    req,
				}, nil
			default:
				return nil, fmt.Errorf("unexpected host %s", req.URL.Host)
			}
		})

		imgRef, err := name.NewDigest("reg.example.com/team/foreign@" + manHash.String())
		if err != nil {
			t.Fatal(err)
		}
		rImg, err := remote.Image(imgRef, remote.WithTransport(foreignRT))
		if err != nil {
			t.Fatal(err)
		}
		layers, err := rImg.Layers()
		if err != nil || len(layers) != 1 {
			t.Fatalf("%s: Layers() = %d (%v)", tc.name, len(layers), err)
		}
		_, rawErr := layers[0].Compressed()
		if rawErr == nil {
			t.Fatalf("%s: Compressed() succeeded unexpectedly", tc.name)
		}
		wErr := WrapRegistryError(rawErr)
		var fRE *RegistryError
		if !errors.As(wErr, &fRE) || !errors.Is(wErr, ErrRegistry) {
			t.Fatalf("%s: WrapRegistryError = %v, want *RegistryError", tc.name, wErr)
		}
		if fRE.Method != "GET" || fRE.URL != "https://cdnuser:xxxxx@cdn.example.com/blobs/layer1" || fRE.StatusCode != tc.statusCode || fRE.Unwrap() != nil {
			t.Fatalf("%s: RegistryError = %+v", tc.name, fRE)
		}
		if got := errors.Is(wErr, ErrNotFound); got != tc.wantNotFound {
			t.Fatalf("%s: Is(ErrNotFound) = %v, want %v", tc.name, got, tc.wantNotFound)
		}
		if wErr.Error() != tc.wantText {
			t.Fatalf("%s: Error() = %q, want %q", tc.name, wErr.Error(), tc.wantText)
		}
	}

	// 3. pingParallel multierrs combining https http.ErrSchemeMismatch *url.Error with
	//    http context.DeadlineExceeded / context.Canceled *url.Error (both unit and end-to-end).
	joined := errors.Join(
		&url.Error{Op: "Get", URL: "https://u:sec-https@127.0.0.1:5000/v2/", Err: http.ErrSchemeMismatch},
		&url.Error{Op: "Get", URL: "http://u:sec-http@127.0.0.1:5000/v2/", Err: context.DeadlineExceeded},
	)
	wJoined := WrapRegistryError(joined)
	var jRE *RegistryError
	if !errors.As(wJoined, &jRE) || !errors.Is(wJoined, ErrRegistry) || !errors.Is(wJoined, context.DeadlineExceeded) {
		t.Fatalf("wJoined = %v, want *RegistryError + context.DeadlineExceeded", wJoined)
	}
	if jRE.Method != "GET" || jRE.URL != "http://u:xxxxx@127.0.0.1:5000/v2/" {
		t.Fatalf("jRE Method/URL = %q / %q, want GET / http://u:xxxxx@127.0.0.1:5000/v2/", jRE.Method, jRE.URL)
	}
	if strings.Contains(wJoined.Error(), "sec-https") || strings.Contains(wJoined.Error(), "sec-http") {
		t.Fatalf("wJoined leaked password: %q", wJoined.Error())
	}

	// End-to-end ggcr_transport.Ping against localhost (triggers actual pingParallel multierrs).
	localReg, err := name.NewRegistry("127.0.0.1:5000")
	if err != nil {
		t.Fatal(err)
	}
	for _, wantCtxErr := range []error{context.DeadlineExceeded, context.Canceled} {
		ctx, cancel := context.WithCancel(context.Background())
		pingRT := roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.URL.Scheme == "https" {
				return nil, http.ErrSchemeMismatch
			}
			if wantCtxErr == context.Canceled {
				cancel()
				return nil, req.Context().Err()
			}
			return nil, context.DeadlineExceeded
		})
		_, rawPingErr := ggcr_transport.Ping(ctx, localReg, pingRT)
		cancel()
		if rawPingErr == nil {
			t.Fatal("expected pingParallel error")
		}
		wPing := WrapRegistryError(rawPingErr)
		var pRE *RegistryError
		if !errors.As(wPing, &pRE) || !errors.Is(wPing, ErrRegistry) || !errors.Is(wPing, wantCtxErr) {
			t.Fatalf("wPing (%v) = %v, want *RegistryError matching %v", wantCtxErr, wPing, wantCtxErr)
		}
		if pRE.Method != "GET" || pRE.URL != "http://127.0.0.1:5000/v2/" {
			t.Fatalf("pRE Method/URL = %q / %q, want GET / http://127.0.0.1:5000/v2/", pRE.Method, pRE.URL)
		}
	}

	// 4. pingParallel multierrs combining https *url.Error{Err: io.EOF} with http
	//    *ggcr_transport.Error HTTP 500 carrying secret body, headers, and URL password.
	ping500RT := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Scheme == "https" {
			return nil, io.EOF
		}
		cloned := req.Clone(req.Context())
		u500, uerr := url.Parse("http://pinguser:ping-500-secret@127.0.0.1:5000/v2/")
		if uerr != nil {
			t.Fatal(uerr)
		}
		cloned.URL = u500
		cloned.Header = http.Header{"Authorization": []string{"Bearer ping-500-header-secret"}}
		return &http.Response{
			StatusCode: http.StatusInternalServerError,
			Status:     "500 PingSecretServerReason",
			Body:       io.NopCloser(strings.NewReader(`{"errors":[{"code":"UNKNOWN","message":"ping-500-body-secret"}]}`)),
			Request:    cloned,
		}, nil
	})
	_, rawPing500 := ggcr_transport.Ping(context.Background(), localReg, ping500RT)
	if rawPing500 == nil {
		t.Fatal("expected pingParallel HTTP 500 error")
	}
	wPing500 := WrapRegistryError(rawPing500)
	var p500RE *RegistryError
	if !errors.As(wPing500, &p500RE) || !errors.Is(wPing500, ErrRegistry) {
		t.Fatalf("wPing500 = %T (%v), want *RegistryError", wPing500, wPing500)
	}
	if p500RE.StatusCode != http.StatusInternalServerError || p500RE.Method != "GET" || p500RE.URL != "http://pinguser:xxxxx@127.0.0.1:5000/v2/" {
		t.Fatalf("p500RE = %+v, want GET http://pinguser:xxxxx@127.0.0.1:5000/v2/ 500", p500RE)
	}
	var leakedPingTE *ggcr_transport.Error
	var leakedPingUE *url.Error
	if errors.As(wPing500, &leakedPingTE) || errors.As(wPing500, &leakedPingUE) {
		t.Fatalf("wPing500 retained upstream transport/url error: %v", p500RE.Unwrap())
	}
	for _, secret := range []string{"ping-500-secret", "ping-500-header-secret", "ping-500-body-secret", "PingSecretServerReason"} {
		if strings.Contains(wPing500.Error(), secret) {
			t.Fatalf("wPing500 leaked %q in %q", secret, wPing500.Error())
		}
	}

	// 5. pingParallel multierrs combining https http.ErrSchemeMismatch with http
	//    *net.OpError timeout (and non-net.Error io.EOF fallback), ranking http above https.
	pingNetRT := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Scheme == "https" {
			return nil, http.ErrSchemeMismatch
		}
		return nil, &net.OpError{Op: "dial", Net: "tcp", Err: fakeTimeoutNetError{}}
	})
	_, rawPingNet := ggcr_transport.Ping(context.Background(), localReg, pingNetRT)
	if rawPingNet == nil {
		t.Fatal("expected pingParallel net.OpError")
	}
	wPingNet := WrapRegistryError(rawPingNet)
	var pNetRE *RegistryError
	if !errors.As(wPingNet, &pNetRE) || !errors.Is(wPingNet, ErrRegistry) {
		t.Fatalf("wPingNet = %T (%v), want *RegistryError", wPingNet, wPingNet)
	}
	if pNetRE.Method != "GET" || pNetRE.URL != "http://127.0.0.1:5000/v2/" {
		t.Fatalf("pNetRE Method/URL = %q / %q, want GET / http://127.0.0.1:5000/v2/", pNetRE.Method, pNetRE.URL)
	}
	var pingNetErr net.Error
	if !errors.As(wPingNet, &pingNetErr) || !pingNetErr.Timeout() {
		t.Fatalf("wPingNet lost net.Error timeout cause: %v", wPingNet)
	}

	pingEOFRT := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.URL.Scheme == "https" {
			return nil, http.ErrSchemeMismatch
		}
		return nil, io.EOF
	})
	_, rawPingEOF := ggcr_transport.Ping(context.Background(), localReg, pingEOFRT)
	if rawPingEOF == nil {
		t.Fatal("expected pingParallel io.EOF error")
	}
	wPingEOF := WrapRegistryError(rawPingEOF)
	var pEOFRE *RegistryError
	if !errors.As(wPingEOF, &pEOFRE) || pEOFRE.URL != "http://127.0.0.1:5000/v2/" || !errors.Is(wPingEOF, io.EOF) {
		t.Fatalf("wPingEOF = %+v (%v), want http://127.0.0.1:5000/v2/ wrapping io.EOF", pEOFRE, wPingEOF)
	}

	// 6. Real url.Parse (*url.Error{Op: "parse"}) errors:
	//    (a) End-to-end HTTP 401 WWW-Authenticate challenge with unparseable realm URL carrying credentials
	//    (b) End-to-end foreign layer with unparseable URL carrying credentials
	//    (c) Bare url.Parse error without an HTTP *url.Error
	//    None may synthesize fake Method: "PARSE" or retain raw *url.Error in Unwrap().
	badRealmRT := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		h := make(http.Header)
		h.Set("WWW-Authenticate", `Bearer realm="https://alice:e2e-realm-parse-secret@auth.example.com:badport/token",service="reg.example.com"`)
		return &http.Response{
			StatusCode: http.StatusUnauthorized,
			Status:     "401 Unauthorized",
			Header:     h,
			Body:       io.NopCloser(strings.NewReader("")),
			Request:    req,
		}, nil
	})
	_, rawBadRealmErr := ggcr_transport.NewWithContext(context.Background(), reg, authn.Anonymous, badRealmRT, []string{"repository:team/app:pull"})
	if rawBadRealmErr == nil {
		t.Fatal("expected WWW-Authenticate realm url.Parse error")
	}
	wBadRealm := WrapRegistryError(rawBadRealmErr)
	var realmRE *RegistryError
	if !errors.As(wBadRealm, &realmRE) || !errors.Is(wBadRealm, ErrRegistry) {
		t.Fatalf("wBadRealm = %T (%v), want *RegistryError", wBadRealm, wBadRealm)
	}
	if realmRE.Method != "" || realmRE.URL != "" {
		t.Fatalf("realmRE synthesized Method=%q URL=%q from url.Parse error, want empty", realmRE.Method, realmRE.URL)
	}
	if errors.As(wBadRealm, &leakedPingUE) {
		t.Fatalf("wBadRealm retained raw *url.Error in Unwrap: %v", leakedPingUE)
	}
	if !strings.Contains(wBadRealm.Error(), `invalid realm in www-authenticate: parsing realm "<redacted>"`) {
		t.Fatalf("wBadRealm = %q, want sanitized invalid realm message", wBadRealm.Error())
	}
	for cur := wBadRealm; cur != nil; cur = errors.Unwrap(cur) {
		if strings.Contains(cur.Error(), "e2e-realm-parse-secret") {
			t.Fatalf("wBadRealm leaked password in %q", cur.Error())
		}
	}

	// End-to-end foreign layer with unparseable URL carrying credentials.
	badForeignMan := v1.Manifest{
		SchemaVersion: 2,
		MediaType:     types.OCIManifestSchema1,
		Config:        v1.Descriptor{MediaType: types.OCIConfigJSON, Size: int64(len(cfgBytes)), Digest: cfgHash},
		Layers: []v1.Descriptor{{
			MediaType: types.DockerForeignLayer,
			Size:      int64(len(layerBytes)),
			Digest:    layerHash,
			URLs:      []string{"https://cdnuser:foreign-parse-secret@cdn.example.com:badport/blobs/layer1"},
		}},
	}
	badForeignManRaw, err := json.Marshal(badForeignMan)
	if err != nil {
		t.Fatal(err)
	}
	badForeignSum := sha256.Sum256(badForeignManRaw)
	badForeignHash := v1.Hash{Algorithm: "sha256", Hex: hex.EncodeToString(badForeignSum[:])}
	badForeignRT := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		switch req.URL.Path {
		case "/v2/":
			return &http.Response{StatusCode: http.StatusOK, Status: "200 OK", Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
		case "/v2/team/foreign/manifests/" + badForeignHash.String():
			h := make(http.Header)
			h.Set("Content-Type", string(types.OCIManifestSchema1))
			return &http.Response{StatusCode: http.StatusOK, Status: "200 OK", Header: h, Body: io.NopCloser(bytes.NewReader(badForeignManRaw)), Request: req}, nil
		default:
			return &http.Response{StatusCode: http.StatusNotFound, Status: "404 Not Found", Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
		}
	})
	badForeignRef, err := name.NewDigest("reg.example.com/team/foreign@" + badForeignHash.String())
	if err != nil {
		t.Fatal(err)
	}
	badForeignImg, err := remote.Image(badForeignRef, remote.WithTransport(badForeignRT))
	if err != nil {
		t.Fatal(err)
	}
	badForeignLayers, err := badForeignImg.Layers()
	if err != nil || len(badForeignLayers) != 1 {
		t.Fatalf("badForeignImg.Layers() = %d (%v)", len(badForeignLayers), err)
	}
	_, rawBadForeignErr := badForeignLayers[0].Compressed()
	if rawBadForeignErr == nil {
		t.Fatal("expected foreign layer url.Parse error")
	}
	wBadForeign := WrapRegistryError(rawBadForeignErr)
	var badForeignRE *RegistryError
	if !errors.As(wBadForeign, &badForeignRE) || badForeignRE.Method != "" || errors.As(wBadForeign, &leakedPingUE) {
		t.Fatalf("wBadForeign = %+v (leakedUE=%v), want empty Method and zero *url.Error", badForeignRE, leakedPingUE)
	}
	if !strings.Contains(wBadForeign.Error(), `parsing foreign layer URL "<redacted>"`) {
		t.Fatalf("wBadForeign = %q, want sanitized parsing foreign layer URL message", wBadForeign.Error())
	}
	for cur := wBadForeign; cur != nil; cur = errors.Unwrap(cur) {
		if strings.Contains(cur.Error(), "foreign-parse-secret") {
			t.Fatalf("wBadForeign leaked password in %q", cur.Error())
		}
	}

	// Bare real url.Parse error without any ggcr prefix or HTTP *url.Error.
	_, bareParseErr := url.Parse("https://alice:bare-parse-secret@auth.example.com:badport/token")
	if bareParseErr == nil {
		t.Fatal("expected url.Parse error")
	}
	wBareParse := WrapRegistryError(bareParseErr)
	var bareParseRE *RegistryError
	if !errors.As(wBareParse, &bareParseRE) || bareParseRE.Method != "" || bareParseRE.URL != "" {
		t.Fatalf("bareParseRE = %+v, want empty Method and URL", bareParseRE)
	}
	if errors.As(wBareParse, &leakedPingUE) {
		t.Fatalf("wBareParse retained raw *url.Error in Unwrap: %v", leakedPingUE)
	}
	for cur := wBareParse; cur != nil; cur = errors.Unwrap(cur) {
		if strings.Contains(cur.Error(), "bare-parse-secret") {
			t.Fatalf("wBareParse leaked password in %q", cur.Error())
		}
	}

	// 7. IsRegistryVerificationError matches go-containerregistry's 100 MiB HTTP-200
	//    manifest body limit while rejecting the 64 KiB HTTP non-2xx error/token body limit.
	if !IsRegistryVerificationError(errors.New("body exceeds 104857600 byte limit")) {
		t.Fatal("IsRegistryVerificationError rejected 104857600 manifest limit")
	}
	if IsRegistryVerificationError(errors.New("body exceeds 65536 byte limit")) {
		t.Fatal("IsRegistryVerificationError misclassified 65536 error/token body limit as verification error")
	}
}

func TestWrapRegistryErrorLocationRedirectForeignStatusAndTruncatedURL(t *testing.T) {
	// 1. Real net/http 302 redirect to an unparseable credentialed Location URL carrying a #fragment.
	//    net/url.Parse strips #frag from *url.Error.URL while net/http formats the full header in %q.
	const locSecret = "secret-location-frag-pw"
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v2/":
			w.WriteHeader(http.StatusOK)
		default:
			w.Header().Set("Location", "https://alice:"+locSecret+"@cdn.example.com:badport/blob#frag")
			w.WriteHeader(http.StatusFound)
		}
	}))
	t.Cleanup(srv.Close)

	srvURL, err := url.Parse(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	ref, err := name.ParseReference(srvURL.Host+"/team/redir:v1", name.Insecure)
	if err != nil {
		t.Fatal(err)
	}
	_, rawLocErr := remote.Get(ref, remote.WithTransport(srv.Client().Transport), remote.WithRetryBackoff(remote.Backoff{Steps: 1}))
	if rawLocErr == nil {
		t.Fatal("expected 302 Location parse error from net/http")
	}
	wLoc := WrapRegistryError(rawLocErr)
	var locRE *RegistryError
	if !errors.As(wLoc, &locRE) || !errors.Is(wLoc, ErrRegistry) {
		t.Fatalf("wLoc = %T (%v), want *RegistryError", wLoc, wLoc)
	}
	var leakedUE *url.Error
	if errors.As(wLoc, &leakedUE) {
		t.Fatalf("wLoc retained raw *url.Error in Unwrap: %v", leakedUE)
	}
	if !strings.Contains(wLoc.Error(), "invalid port after host") {
		t.Fatalf("wLoc = %q, want closed stdlib reason \"invalid port after host\"", wLoc.Error())
	}
	if strings.Contains(wLoc.Error(), "badport") {
		t.Fatalf("wLoc = %q, leaked dynamic port token \"badport\"", wLoc.Error())
	}
	for cur := wLoc; cur != nil; cur = errors.Unwrap(cur) {
		if strings.Contains(cur.Error(), locSecret) {
			t.Fatalf("wLoc leaked %q in chain node %q", locSecret, cur.Error())
		}
	}

	// End-to-end HTTP 302 Location, HTTP 401 WWW-Authenticate realm, foreign-layer URLs,
	// and bare url.Parse across passwords containing '/', '?', '#' and bracketed '[user:pw]' hosts.
	const advSecret = "s3cr3t"
	regAdv, err := name.NewRegistry("reg.example.com")
	if err != nil {
		t.Fatal(err)
	}
	advLayerBytes := []byte("adv-foreign-parse-payload")
	advLayerSum := sha256.Sum256(advLayerBytes)
	advLayerHash := v1.Hash{Algorithm: "sha256", Hex: hex.EncodeToString(advLayerSum[:])}
	advCfgBytes := []byte(`{"architecture":"amd64","os":"linux","rootfs":{"type":"layers","diff_ids":["` + advLayerHash.String() + `"]}}`)
	advCfgSum := sha256.Sum256(advCfgBytes)
	advCfgHash := v1.Hash{Algorithm: "sha256", Hex: hex.EncodeToString(advCfgSum[:])}

	for _, adv := range []struct {
		name       string
		rawURL     string
		wantReason string
	}{
		{
			name:       "password-with-fragment-hash",
			rawURL:     "https://alice:" + advSecret + "#frag@cdn.example.com/blob",
			wantReason: "invalid port after host",
		},
		{
			name:       "password-with-slash",
			rawURL:     "https://alice:" + advSecret + "/v1@auth.example.com/token",
			wantReason: "invalid port after host",
		},
		{
			name:       "password-with-query-question",
			rawURL:     "https://cdnuser:" + advSecret + "?sig=1@cdn.example.com/blobs/1",
			wantReason: "invalid port after host",
		},
		{
			name:       "bracketed-authority-host",
			rawURL:     "https://[alice:" + advSecret + "]/blob",
			wantReason: "invalid host",
		},
	} {
		// (a) Real net/http 302 Location redirect.
		advLocSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/v2/":
				w.WriteHeader(http.StatusOK)
			default:
				w.Header().Set("Location", adv.rawURL)
				w.WriteHeader(http.StatusFound)
			}
		}))
		advSrvURL, perr := url.Parse(advLocSrv.URL)
		if perr != nil {
			advLocSrv.Close()
			t.Fatal(perr)
		}
		advRef, perr := name.ParseReference(advSrvURL.Host+"/team/redir:v1", name.Insecure)
		if perr != nil {
			advLocSrv.Close()
			t.Fatal(perr)
		}
		_, rawAdvLocErr := remote.Get(advRef, remote.WithTransport(advLocSrv.Client().Transport), remote.WithRetryBackoff(remote.Backoff{Steps: 1}))
		advLocSrv.Close()
		if rawAdvLocErr == nil {
			t.Fatalf("%s: expected 302 Location parse error", adv.name)
		}
		wAdvLoc := WrapRegistryError(rawAdvLocErr)
		wantLocSuffix := `failed to parse Location header "<redacted>": ` + adv.wantReason
		if !strings.HasSuffix(wAdvLoc.Error(), wantLocSuffix) {
			t.Fatalf("%s Location: got %q, want suffix %q", adv.name, wAdvLoc.Error(), wantLocSuffix)
		}
		for cur := wAdvLoc; cur != nil; cur = errors.Unwrap(cur) {
			if strings.Contains(cur.Error(), advSecret) {
				t.Fatalf("%s Location: leaked %q in %q", adv.name, advSecret, cur.Error())
			}
		}

		// (b) Real HTTP 401 WWW-Authenticate Bearer realm challenge.
		advRealmRT := roundTripFunc(func(req *http.Request) (*http.Response, error) {
			h := make(http.Header)
			h.Set("WWW-Authenticate", `Bearer realm="`+adv.rawURL+`",service="reg.example.com"`)
			return &http.Response{
				StatusCode: http.StatusUnauthorized,
				Status:     "401 Unauthorized",
				Header:     h,
				Body:       io.NopCloser(strings.NewReader("")),
				Request:    req,
			}, nil
		})
		_, rawAdvRealmErr := ggcr_transport.NewWithContext(context.Background(), regAdv, authn.Anonymous, advRealmRT, []string{"repository:team/app:pull"})
		if rawAdvRealmErr == nil {
			t.Fatalf("%s: expected 401 realm parse error", adv.name)
		}
		wAdvRealm := WrapRegistryError(rawAdvRealmErr)
		wantRealm := `ocifs: registry: invalid realm in www-authenticate: parsing realm "<redacted>": ` + adv.wantReason
		if wAdvRealm.Error() != wantRealm {
			t.Fatalf("%s realm: got %q, want %q", adv.name, wAdvRealm.Error(), wantRealm)
		}
		for cur := wAdvRealm; cur != nil; cur = errors.Unwrap(cur) {
			if strings.Contains(cur.Error(), advSecret) {
				t.Fatalf("%s realm: leaked %q in %q", adv.name, advSecret, cur.Error())
			}
		}

		// (c) Real foreign-layer URLs descriptor.
		advMan := v1.Manifest{
			SchemaVersion: 2,
			MediaType:     types.OCIManifestSchema1,
			Config:        v1.Descriptor{MediaType: types.OCIConfigJSON, Size: int64(len(advCfgBytes)), Digest: advCfgHash},
			Layers: []v1.Descriptor{{
				MediaType: types.DockerForeignLayer,
				Size:      int64(len(advLayerBytes)),
				Digest:    advLayerHash,
				URLs:      []string{adv.rawURL},
			}},
		}
		advManRaw, merr := json.Marshal(advMan)
		if merr != nil {
			t.Fatal(merr)
		}
		advManSum := sha256.Sum256(advManRaw)
		advManHash := v1.Hash{Algorithm: "sha256", Hex: hex.EncodeToString(advManSum[:])}
		advForeignRT := roundTripFunc(func(req *http.Request) (*http.Response, error) {
			switch req.URL.Path {
			case "/v2/":
				return &http.Response{StatusCode: http.StatusOK, Status: "200 OK", Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
			case "/v2/team/foreign/manifests/" + advManHash.String():
				h := make(http.Header)
				h.Set("Content-Type", string(types.OCIManifestSchema1))
				return &http.Response{StatusCode: http.StatusOK, Status: "200 OK", Header: h, Body: io.NopCloser(bytes.NewReader(advManRaw)), Request: req}, nil
			default:
				return &http.Response{StatusCode: http.StatusNotFound, Status: "404 Not Found", Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
			}
		})
		advForeignRef, rerr := name.NewDigest("reg.example.com/team/foreign@" + advManHash.String())
		if rerr != nil {
			t.Fatal(rerr)
		}
		advForeignImg, ierr := remote.Image(advForeignRef, remote.WithTransport(advForeignRT))
		if ierr != nil {
			t.Fatal(ierr)
		}
		advLayers, lerr := advForeignImg.Layers()
		if lerr != nil || len(advLayers) != 1 {
			t.Fatalf("%s: Layers() = %d (%v)", adv.name, len(advLayers), lerr)
		}
		_, rawAdvForeignErr := advLayers[0].Compressed()
		if rawAdvForeignErr == nil {
			t.Fatalf("%s: expected foreign layer URL parse error", adv.name)
		}
		wAdvForeign := WrapRegistryError(rawAdvForeignErr)
		wantForeign := `ocifs: registry: parsing foreign layer URL "<redacted>": ` + adv.wantReason
		if wAdvForeign.Error() != wantForeign {
			t.Fatalf("%s foreign: got %q, want %q", adv.name, wAdvForeign.Error(), wantForeign)
		}
		for cur := wAdvForeign; cur != nil; cur = errors.Unwrap(cur) {
			if strings.Contains(cur.Error(), advSecret) {
				t.Fatalf("%s foreign: leaked %q in %q", adv.name, advSecret, cur.Error())
			}
		}

		// (d) Real bare url.Parse.
		_, rawAdvBareErr := url.Parse(adv.rawURL)
		if rawAdvBareErr == nil {
			t.Fatalf("%s: expected bare url.Parse error", adv.name)
		}
		wAdvBare := WrapRegistryError(rawAdvBareErr)
		wantBare := "ocifs: registry: invalid registry URL: " + adv.wantReason
		if wAdvBare.Error() != wantBare {
			t.Fatalf("%s bare: got %q, want %q", adv.name, wAdvBare.Error(), wantBare)
		}
		for cur := wAdvBare; cur != nil; cur = errors.Unwrap(cur) {
			if strings.Contains(cur.Error(), advSecret) {
				t.Fatalf("%s bare: leaked %q in %q", adv.name, advSecret, cur.Error())
			}
		}
	}

	// Paired negative control: a typed sentinel error containing non-URL quoted tokens
	// like "10s" and ":443" is preserved intact in Unwrap().
	wBenign := WrapRegistryError(errBenignQuotedPort)
	if !errors.Is(wBenign, ErrRegistry) || !errors.Is(wBenign, errBenignQuotedPort) {
		t.Fatalf("WrapRegistryError flattened non-URL quoted sentinel: %v (unwrap=%T)", wBenign, errors.Unwrap(wBenign))
	}

	// Unquoted IPv6 URL with trailing colon punctuation redacts credentials while keeping [::1]:5000 intact.
	wIPv6 := WrapRegistryError(errors.New("GET https://alice:ipv6-secret-pw@[::1]:5000/v2/app/blobs/1: Content-Length header 5 does not match expected size 9"))
	if strings.Contains(wIPv6.Error(), "ipv6-secret-pw") || !strings.Contains(wIPv6.Error(), "https://alice:xxxxx@[::1]:5000/v2/app/blobs/1:") {
		t.Fatalf("wIPv6 = %q, want redacted IPv6 URL with trailing colon", wIPv6.Error())
	}

	// 2. Foreign-layer GET with non-standard status lines: "", "500\tSecretReason", and "999 SecretReason".
	layerBytes := []byte("foreign-status-edge-payload")
	layerSum := sha256.Sum256(layerBytes)
	layerHash := v1.Hash{Algorithm: "sha256", Hex: hex.EncodeToString(layerSum[:])}
	cfgBytes := []byte(`{"architecture":"amd64","os":"linux","rootfs":{"type":"layers","diff_ids":["` + layerHash.String() + `"]}}`)
	cfgSum := sha256.Sum256(cfgBytes)
	cfgHash := v1.Hash{Algorithm: "sha256", Hex: hex.EncodeToString(cfgSum[:])}

	for _, tc := range []struct {
		name           string
		statusCode     int
		statusHeader   string
		urlSecret      string
		reasonSecret   string
		wantStatusCode int
		wantSentinel   error
	}{
		{
			name:           "empty-status-line",
			statusCode:     http.StatusInternalServerError,
			statusHeader:   "",
			urlSecret:      "foreign-empty-status-pw",
			wantStatusCode: 0,
			wantSentinel:   ErrUnexpectedHTTPStatus,
		},
		{
			name:           "tab-delimited-500-status",
			statusCode:     http.StatusInternalServerError,
			statusHeader:   "500\tSecretTabDelimitedReason",
			urlSecret:      "foreign-tab-status-pw",
			reasonSecret:   "SecretTabDelimitedReason",
			wantStatusCode: http.StatusInternalServerError,
			wantSentinel:   nil,
		},
		{
			name:           "out-of-range-999-status",
			statusCode:     999,
			statusHeader:   "999 SecretOutOfRangeReason",
			urlSecret:      "foreign-999-status-pw",
			reasonSecret:   "SecretOutOfRangeReason",
			wantStatusCode: 0,
			wantSentinel:   ErrUnexpectedHTTPStatus,
		},
	} {
		man := v1.Manifest{
			SchemaVersion: 2,
			MediaType:     types.OCIManifestSchema1,
			Config:        v1.Descriptor{MediaType: types.OCIConfigJSON, Size: int64(len(cfgBytes)), Digest: cfgHash},
			Layers: []v1.Descriptor{{
				MediaType: types.DockerForeignLayer,
				Size:      int64(len(layerBytes)),
				Digest:    layerHash,
				URLs:      []string{"https://cdnuser:" + tc.urlSecret + "@cdn.example.com/blobs/layer1"},
			}},
		}
		manRaw, err := json.Marshal(man)
		if err != nil {
			t.Fatal(err)
		}
		manSum := sha256.Sum256(manRaw)
		manHash := v1.Hash{Algorithm: "sha256", Hex: hex.EncodeToString(manSum[:])}

		rt := roundTripFunc(func(req *http.Request) (*http.Response, error) {
			switch req.URL.Host {
			case "reg.example.com":
				switch req.URL.Path {
				case "/v2/":
					return &http.Response{StatusCode: http.StatusOK, Status: "200 OK", Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
				case "/v2/team/foreign/manifests/" + manHash.String():
					h := make(http.Header)
					h.Set("Content-Type", string(types.OCIManifestSchema1))
					return &http.Response{StatusCode: http.StatusOK, Status: "200 OK", Header: h, Body: io.NopCloser(bytes.NewReader(manRaw)), Request: req}, nil
				default:
					return &http.Response{StatusCode: http.StatusNotFound, Status: "404 Not Found", Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
				}
			case "cdn.example.com":
				return &http.Response{
					StatusCode: tc.statusCode,
					Status:     tc.statusHeader,
					Body:       io.NopCloser(strings.NewReader("secret-foreign-body")),
					Request:    req,
				}, nil
			default:
				return nil, fmt.Errorf("unexpected host %s", req.URL.Host)
			}
		})

		imgRef, err := name.NewDigest("reg.example.com/team/foreign@" + manHash.String())
		if err != nil {
			t.Fatal(err)
		}
		rImg, err := remote.Image(imgRef, remote.WithTransport(rt))
		if err != nil {
			t.Fatal(err)
		}
		layers, err := rImg.Layers()
		if err != nil || len(layers) != 1 {
			t.Fatalf("%s: Layers() = %d (%v)", tc.name, len(layers), err)
		}
		_, rawErr := layers[0].Compressed()
		if rawErr == nil {
			t.Fatalf("%s: Compressed() succeeded unexpectedly", tc.name)
		}
		wErr := WrapRegistryError(rawErr)
		var fRE *RegistryError
		if !errors.As(wErr, &fRE) || !errors.Is(wErr, ErrRegistry) {
			t.Fatalf("%s: WrapRegistryError = %v, want *RegistryError", tc.name, wErr)
		}
		if fRE.Method != http.MethodGet || fRE.URL != "https://cdnuser:xxxxx@cdn.example.com/blobs/layer1" || fRE.StatusCode != tc.wantStatusCode {
			t.Fatalf("%s: RegistryError = %+v, want GET redactedURL status=%d", tc.name, fRE, tc.wantStatusCode)
		}
		if tc.wantSentinel != nil {
			if !errors.Is(wErr, tc.wantSentinel) {
				t.Fatalf("%s: errors.Is(wErr, %v) = false (unwrap=%v)", tc.name, tc.wantSentinel, fRE.Unwrap())
			}
		} else if fRE.Unwrap() != nil {
			t.Fatalf("%s: Unwrap() = %v, want nil", tc.name, fRE.Unwrap())
		}
		for cur := wErr; cur != nil; cur = errors.Unwrap(cur) {
			if strings.Contains(cur.Error(), tc.urlSecret) {
				t.Fatalf("%s: leaked URL password %q in %q", tc.name, tc.urlSecret, cur.Error())
			}
			if tc.reasonSecret != "" && strings.Contains(cur.Error(), tc.reasonSecret) {
				t.Fatalf("%s: leaked status reason %q in %q", tc.name, tc.reasonSecret, cur.Error())
			}
		}
	}

	// 3. Protocol bearer-token and HEAD missing-digest errors classify strictly from closed
	//    safe fields/labels, excluding both leading and trailing secrets at construction.
	for _, tc := range []struct {
		name       string
		err        error
		preSecret  string
		postSecret string
		wantText   string
	}{
		{
			name:       "wrapped-url-before-bearer-truncation",
			err:        errors.New("token exchange at https://alice:pre-bearer-secret@auth.example.com/token: no token in bearer response:\n{\"raw\":\"post-bearer-secret\"}"),
			preSecret:  "pre-bearer-secret",
			postSecret: "post-bearer-secret",
			wantText:   "ocifs: registry: no token in bearer response",
		},
		{
			name: "joined-url-error-and-bearer-truncation",
			err: errors.Join(
				errors.New("HEAD https://bob:pre-join-secret@reg.example.com/v2/team/app/manifests/v1: response did not include Docker-Content-Digest"),
				errors.New("no token in bearer response:\n{\"raw\":\"post-join-secret\"}"),
			),
			preSecret:  "pre-join-secret",
			postSecret: "post-join-secret",
			wantText:   "ocifs: registry HEAD https://bob:xxxxx@reg.example.com/v2/team/app/manifests/v1: response did not include Docker-Content-Digest",
		},
	} {
		w := WrapRegistryError(tc.err)
		var re *RegistryError
		if !errors.As(w, &re) || !errors.Is(w, ErrRegistry) {
			t.Fatalf("%s: WrapRegistryError = %v, want *RegistryError", tc.name, w)
		}
		if w.Error() != tc.wantText {
			t.Fatalf("%s: wrapped error = %q, want %q", tc.name, w.Error(), tc.wantText)
		}
		for cur := w; cur != nil; cur = errors.Unwrap(cur) {
			if strings.Contains(cur.Error(), tc.preSecret) || strings.Contains(cur.Error(), tc.postSecret) {
				t.Fatalf("%s: leaked secret in %q", tc.name, cur.Error())
			}
		}
	}
}

func TestPropertyWrapRegistryErrorNeverLeaksSecrets(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		secretCore := "SECRET_" + rapid.StringMatching(`[A-Za-z0-9]{12,24}`).Draw(rt, "secretCore")
		secret := rapid.OneOf(
			rapid.Just(secretCore),
			rapid.Map(
				rapid.SampledFrom([]string{"1234,", "1234;", "my'", "1234)", "1234(", "99,a'b;"}),
				func(pfx string) string { return pfx + secretCore },
			),
		).Draw(rt, "secret")

		in := rapid.OneOf(
			rapid.Just(errors.New("no token in bearer response:\n"+secret)),
			rapid.Just(errors.New("malformed www-authenticate, missing realm: "+secret)),
			rapid.Just(errors.New("failed to parse link header: missing '<' in: "+secret)),
			rapid.Just(errors.New("failed to parse link header: missing '>' in: <"+secret)),
			rapid.Custom(func(rt *rapid.T) error {
				user := rapid.StringMatching(`[a-z]{3,10}`).Draw(rt, "user")
				host := rapid.StringMatching(`[a-z]{3,8}\.example\.com`).Draw(rt, "host")
				status := rapid.SampledFrom([]int{400, 401, 403, 404, 429, 500, 502, 503}).Draw(rt, "status")
				validCodes := rapid.SliceOfN(rapid.SampledFrom([]string{
					"MANIFEST_UNKNOWN", "NAME_UNKNOWN", "BLOB_UNKNOWN", "UNAUTHORIZED", "DENIED", "TOOMANYREQUESTS",
				}), 0, 3).Draw(rt, "validCodes")
				badCodes := rapid.SliceOfN(rapid.SampledFrom([]string{
					"lower_bad", "BAD-DASH", "BAD SPACE", "", strings.Repeat("X", 65),
				}), 0, 2).Draw(rt, "badCodes")

				u, _ := url.Parse("https://" + user + ":" + secret + "@" + host + "/v2/team/app/manifests/v1")
				var diags []ggcr_transport.Diagnostic
				for _, c := range validCodes {
					diags = append(diags, ggcr_transport.Diagnostic{Code: ggcr_transport.ErrorCode(c), Message: secret, Detail: secret})
				}
				for _, c := range badCodes {
					diags = append(diags, ggcr_transport.Diagnostic{Code: ggcr_transport.ErrorCode(c), Message: secret})
				}
				return &ggcr_transport.Error{
					StatusCode: status,
					Errors:     diags,
					Request: &http.Request{
						Method: http.MethodGet,
						URL:    u,
						Header: http.Header{"Authorization": []string{"Bearer " + secret}},
					},
				}
			}),
			rapid.Custom(func(rt *rapid.T) error {
				user := rapid.StringMatching(`[a-z]{3,10}`).Draw(rt, "user")
				host := rapid.StringMatching(`[a-z]{3,8}\.example\.com`).Draw(rt, "host")
				return &url.Error{
					Op:  "Get",
					URL: "https://" + user + ":" + secret + "@" + host + "/v2/team/app/blobs/sha256:aa",
					Err: context.DeadlineExceeded,
				}
			}),
			rapid.Custom(func(rt *rapid.T) error {
				user := rapid.StringMatching(`[a-z]{3,10}`).Draw(rt, "user")
				host := rapid.StringMatching(`[a-z]{3,8}\.example\.com`).Draw(rt, "host")
				return &url.Error{
					Op:  "Post",
					URL: "https://" + user + ":" + secret + "@" + host + ":badport/v2/",
					Err: fakeTimeoutNetError{},
				}
			}),
			rapid.Custom(func(rt *rapid.T) error {
				user := rapid.StringMatching(`[a-z]{3,10}`).Draw(rt, "user")
				scheme := rapid.SampledFrom([]string{"https", "http", "ftp"}).Draw(rt, "scheme")
				target := scheme + "://" + user + ":" + secret + "@127.0.0.1/token"
				return &url.Error{
					Op:  "Get",
					URL: target,
					Err: fmt.Errorf("refusing token-server redirect to %q: disallowed redirect", target),
				}
			}),
			rapid.Custom(func(rt *rapid.T) error {
				user := rapid.StringMatching(`[a-z]{3,10}`).Draw(rt, "user")
				host := rapid.StringMatching(`[a-z]{3,8}\.example\.com`).Draw(rt, "host")
				status := rapid.SampledFrom([]int{401, 403, 404, 500, 502}).Draw(rt, "status")
				return fmt.Errorf("GET https://%s:%s@%s/blobs/sha256:aa: unexpected status %d %s", user, secret, host, status, secret)
			}),
			rapid.Custom(func(rt *rapid.T) error {
				user := rapid.StringMatching(`[a-z]{3,10}`).Draw(rt, "user")
				return errors.Join(
					&url.Error{Op: "Get", URL: "https://" + user + ":" + secret + "@127.0.0.1:5000/v2/", Err: http.ErrSchemeMismatch},
					&url.Error{Op: "Get", URL: "http://" + user + ":" + secret + "@127.0.0.1:5000/v2/", Err: context.DeadlineExceeded},
				)
			}),
			rapid.Custom(func(rt *rapid.T) error {
				user := rapid.StringMatching(`[a-z]{3,10}`).Draw(rt, "user")
				host := rapid.StringMatching(`[a-z]{3,8}\.example\.com`).Draw(rt, "host")
				return &url.Error{
					Op:  "Get",
					URL: "https://" + user + ":" + secret + "@" + host + "/v2/",
					Err: io.EOF,
				}
			}),
			rapid.Custom(func(rt *rapid.T) error {
				user := rapid.StringMatching(`[a-z]{3,10}`).Draw(rt, "user")
				host := rapid.StringMatching(`[a-z]{3,8}\.example\.com`).Draw(rt, "host")
				_, perr := url.Parse("https://" + user + ":" + secret + "@" + host + ":badport/token")
				return perr
			}),
			rapid.Custom(func(rt *rapid.T) error {
				user := rapid.StringMatching(`[a-z]{3,10}`).Draw(rt, "user")
				host := rapid.StringMatching(`[a-z]{3,8}\.example\.com`).Draw(rt, "host")
				rawRealm := "https://" + user + ":" + secret + "@" + host + ":badport/token"
				_, perr := url.Parse(rawRealm)
				return fmt.Errorf("invalid realm in www-authenticate: parsing realm %q: %w", rawRealm, perr)
			}),
			rapid.Custom(func(rt *rapid.T) error {
				user := rapid.StringMatching(`[a-z]{3,10}`).Draw(rt, "user")
				host := rapid.StringMatching(`[a-z]{3,8}\.example\.com`).Draw(rt, "host")
				locWithFrag := "https://" + user + ":" + secret + "@" + host + ":badport/blob#frag"
				_, perr := url.Parse(locWithFrag)
				return &url.Error{
					Op:  "Get",
					URL: "https://" + host + "/v2/team/app/blobs/sha256:aa",
					Err: fmt.Errorf("failed to parse Location header %q: %w", locWithFrag, perr),
				}
			}),
			rapid.Custom(func(rt *rapid.T) error {
				user := rapid.StringMatching(`[a-z]{3,10}`).Draw(rt, "user")
				host := rapid.StringMatching(`[a-z]{3,8}\.example\.com`).Draw(rt, "host")
				delim := rapid.SampledFrom([]string{"/v1", "?sig=1", "#frag"}).Draw(rt, "pwDelim")
				rawURL := "https://" + user + ":" + secret + delim + "@" + host + "/blob"
				_, perr := url.Parse(rawURL)
				return rapid.SampledFrom([]error{
					perr,
					fmt.Errorf("invalid realm in www-authenticate: parsing realm %q: %w", rawURL, perr),
					fmt.Errorf("parsing foreign layer URL %q: %w", rawURL, perr),
					&url.Error{
						Op:  "Get",
						URL: "https://" + host + "/v2/team/app/blobs/sha256:aa",
						Err: fmt.Errorf("failed to parse Location header %q: %v", rawURL, perr),
					},
					&url.Error{
						Op:  "Get",
						URL: "https://" + host + "/v2/team/app/blobs/sha256:aa",
						Err: fmt.Errorf("failed to parse Location header %q: %w", rawURL, perr),
					},
				}).Draw(rt, "delimPasswordParseErr")
			}),
			rapid.Custom(func(rt *rapid.T) error {
				user := rapid.StringMatching(`[a-z]{3,10}`).Draw(rt, "user")
				host := rapid.StringMatching(`[a-z]{3,8}\.example\.com`).Draw(rt, "host")
				bracketURL := "https://[" + user + ":" + secretCore + "]/blob"
				_, perr := url.Parse(bracketURL)
				return rapid.SampledFrom([]error{
					perr,
					fmt.Errorf("invalid realm in www-authenticate: parsing realm %q: %w", bracketURL, perr),
					fmt.Errorf("parsing foreign layer URL %q: %w", bracketURL, perr),
					&url.Error{
						Op:  "Get",
						URL: "https://" + host + "/v2/team/app/blobs/sha256:aa",
						Err: fmt.Errorf("failed to parse Location header %q: %v", bracketURL, perr),
					},
					&url.Error{
						Op:  "Get",
						URL: "https://" + host + "/v2/team/app/blobs/sha256:aa",
						Err: fmt.Errorf("failed to parse Location header %q: %w", bracketURL, perr),
					},
				}).Draw(rt, "bracketHostParseErr")
			}),
			rapid.Custom(func(rt *rapid.T) error {
				user := rapid.StringMatching(`[a-z]{3,10}`).Draw(rt, "user")
				host := rapid.StringMatching(`[a-z]{3,8}\.example\.com`).Draw(rt, "host")
				rawURL := "https://" + user + ":" + secret + "@" + host + "/v2/"
				return rapid.SampledFrom([]error{
					&url.Error{Op: "parse", URL: rawURL, Err: url.EscapeError("%ZZ" + secret)},
					&url.Error{Op: "parse", URL: rawURL, Err: url.InvalidHostError(secret)},
					&url.Error{Op: "parse", URL: "rel", Err: errors.New("Authorization Bearer " + secret)},
					&url.Error{
						Op:  "Get",
						URL: "https://" + host + "/v2/",
						Err: fmt.Errorf("failed to parse Location header %q: parse %q: Authorization Bearer %s", rawURL, "rel", secret),
					},
				}).Draw(rt, "typedOrUnrecognizedURLParseLeaf")
			}),
			rapid.Custom(func(rt *rapid.T) error {
				user := rapid.StringMatching(`[a-z]{3,10}`).Draw(rt, "user")
				host := rapid.StringMatching(`[a-z]{3,8}\.example\.com`).Draw(rt, "host")
				status := rapid.SampledFrom([]string{"", "500\t" + secret, "999 " + secret, "abc " + secret}).Draw(rt, "weirdStatus")
				return fmt.Errorf("GET https://%s:%s@%s/blobs/sha256:aa: unexpected status %s", user, secret, host, status)
			}),
			rapid.Custom(func(rt *rapid.T) error {
				user := rapid.StringMatching(`[a-z]{3,10}`).Draw(rt, "user")
				host := rapid.StringMatching(`[a-z]{3,8}\.example\.com`).Draw(rt, "host")
				truncPfx := rapid.SampledFrom([]string{
					"no token in bearer response:",
					"malformed www-authenticate, missing realm:",
					"failed to parse link header: missing '<' in:",
					"failed to parse link header: missing '>' in:",
				}).Draw(rt, "truncPfx")
				return fmt.Errorf("HEAD https://%s:%s@%s/v2/app/manifests/v1: %s %s", user, secret, host, truncPfx, secret)
			}),
			rapid.Custom(func(rt *rapid.T) error {
				user := rapid.StringMatching(`[a-z]{3,10}`).Draw(rt, "user")
				host := rapid.StringMatching(`[a-z]{3,8}\.example\.com`).Draw(rt, "host")
				got := rapid.Int64Range(0, 1<<20).Draw(rt, "gotLen")
				want := rapid.Int64Range(0, 1<<20).Draw(rt, "wantLen")
				return fmt.Errorf("GET https://%s:%s@%s/v2/app/blobs/1: Content-Length header %d does not match expected size %d", user, secret, host, got, want)
			}),
			rapid.Custom(func(rt *rapid.T) error {
				user := rapid.StringMatching(`[a-z]{3,10}`).Draw(rt, "user")
				host := rapid.StringMatching(`[a-z]{3,8}\.example\.com`).Draw(rt, "host")
				sfx := rapid.SampledFrom([]string{
					": response did not include Docker-Content-Digest",
					": response did not include Docker-Content-Digest header",
					": response did not include Content-Type header",
				}).Draw(rt, "headSuffix")
				return errors.New("HEAD https://" + user + ":" + secret + "@" + host + "/v2/app/manifests/v1" + sfx)
			}),
			rapid.Custom(func(rt *rapid.T) error {
				return rapid.SampledFrom([]error{
					errors.New(`manifest digest: "sha256:aa" does not match requested digest: "sha256:bb" for "` + secret + `"`),
					errors.New("error verifying " + secret),
					errors.New("//user:" + secret + "@host"),
					errors.New("(https://user:1234)" + secret + "@host"),
					errors.New("{'a':b'vault://u1:" + secret + "@a.io'}"),
					errors.New(`{"err":"https://my user:my ` + secret + `@registry.io"}`),
					errors.New("Bearer " + secret),
				}).Draw(rt, "adversarialUntyped")
			}),
			rapid.Custom(func(rt *rapid.T) error {
				user := rapid.StringMatching(`[a-z]{3,10}`).Draw(rt, "user")
				host := rapid.StringMatching(`[a-z]{3,8}\.example\.com`).Draw(rt, "host")
				innerRE := &RegistryError{
					Method:     "GET",
					URL:        "https://" + host + "/v2/src/blobs/sha256:aa",
					StatusCode: http.StatusBadGateway,
				}
				return &url.Error{
					Op:  "Patch",
					URL: "https://" + user + ":" + secret + "@" + host + "/v2/blobs/uploads/1",
					Err: innerRE,
				}
			}),
			rapid.Custom(func(rt *rapid.T) error {
				user := rapid.StringMatching(`[a-z]{3,10}`).Draw(rt, "user")
				host := rapid.StringMatching(`[a-z]{3,8}\.example\.com`).Draw(rt, "host")
				innerRE := &RegistryError{
					Method:     "GET",
					URL:        "https://" + host + "/v2/src/blobs/sha256:aa",
					StatusCode: http.StatusBadGateway,
				}
				return fmt.Errorf("outer https://%s:%s@%s/v2: %w", user, secret, host, innerRE)
			}),
			rapid.Custom(func(rt *rapid.T) error {
				user := rapid.StringMatching(`[a-z]{3,10}`).Draw(rt, "user")
				host := rapid.StringMatching(`[a-z]{3,8}\.example\.com`).Draw(rt, "host")
				wrapPair := rapid.SampledFrom([][2]string{
					{"", ""},
					{"(", "),"},
					{"'", "'"},
					{"[", "]"},
					{"{", "}"},
				}).Draw(rt, "wrapPair")
				trail := rapid.SampledFrom([]string{"", ".", ":", ",", ";"}).Draw(rt, "trail")
				return fmt.Errorf("vault failure %shttps://%s:%s@%s/v1(a)?q={b}%s%s", wrapPair[0], user, secret, host, trail, wrapPair[1])
			}),
			rapid.Custom(func(rt *rapid.T) error {
				user := rapid.StringMatching(`[a-z]{3,10}`).Draw(rt, "user")
				host := rapid.StringMatching(`[a-z]{3,8}\.example\.com`).Draw(rt, "host")
				delim := rapid.SampledFrom([]string{"[", "]", "{", "}", " "}).Draw(rt, "nonSubDelim")
				msg := fmt.Sprintf(`{"msg":"https://%s:1234%s%s@%s/v1 failed calling https://%s:%s@%s/v2"}`, user, delim, secretCore, host, user, secret, host)
				return errors.New(msg)
			}),
			rapid.Custom(func(rt *rapid.T) error {
				user := rapid.StringMatching(`[a-z]{3,10}`).Draw(rt, "user")
				host := rapid.StringMatching(`[a-z]{3,8}\.example\.com`).Draw(rt, "host")
				msg := fmt.Sprintf(`{"msg":"https://public.example/v1 failed calling https://%s:%s@%s/v1"}`, user, secret, host)
				return errors.New(msg)
			}),
		).Draw(rt, "errCase")

		out := WrapRegistryError(in)
		var re *RegistryError
		if !errors.As(out, &re) || !errors.Is(out, ErrRegistry) {
			rt.Fatalf("WrapRegistryError(%T) = %v, want *RegistryError", in, out)
		}
		if strings.EqualFold(re.Method, "parse") {
			rt.Fatalf("WrapRegistryError synthesized Method=%q", re.Method)
		}
		var te *ggcr_transport.Error
		if errors.As(out, &te) {
			rt.Fatal("retained *ggcr_transport.Error in Unwrap chain")
		}
		var ue *url.Error
		if errors.As(out, &ue) {
			rt.Fatal("retained *url.Error in Unwrap chain")
		}
		for cur := out; cur != nil; cur = errors.Unwrap(cur) {
			if strings.Contains(cur.Error(), secretCore) {
				rt.Fatalf("error chain leaked secret %q in %q", secretCore, cur.Error())
			}
		}
		for _, c := range re.Codes {
			if !validOCIDiagnosticCode(c) {
				rt.Fatalf("invalid diagnostic code retained: %q", c)
			}
		}
	})
}

func TestPropertyValidateContainerSymlinkTarget(t *testing.T) {
	rapid.Check(t, func(rt *rapid.T) {
		parentSegs := rapid.SliceOfN(rapid.SampledFrom([]string{"a", "b", "c", "dir"}), 0, 4).Draw(rt, "parentSegs")
		linkName := rapid.SampledFrom([]string{"link", "bin", "current"}).Draw(rt, "linkName")
		entrySlash := linkName
		if len(parentSegs) > 0 {
			entrySlash = strings.Join(parentSegs, "/") + "/" + linkName
		}

		isAbs := rapid.Bool().Draw(rt, "isAbs")
		targetSegs := rapid.SliceOfN(rapid.SampledFrom([]string{"..", ".", "usr", "lib", "app"}), 1, 6).Draw(rt, "targetSegs")
		target := strings.Join(targetSegs, "/")
		if isAbs {
			target = "/" + target
		}

		// Independent stack oracle: track directory stack from container root.
		var stack []string
		if !isAbs {
			stack = slices.Clone(parentSegs)
		}
		escaped := false
		for _, seg := range targetSegs {
			switch seg {
			case "", ".":
			case "..":
				if len(stack) == 0 {
					escaped = true
				} else {
					stack = stack[:len(stack)-1]
				}
			default:
				stack = append(stack, seg)
			}
			if escaped {
				break
			}
		}

		_, err := ValidateContainerSymlinkTarget(entrySlash, target)
		if escaped && err == nil {
			rt.Fatalf("ValidateContainerSymlinkTarget(%q, %q) succeeded on root-escaping target", entrySlash, target)
		}
		if !escaped && err != nil {
			rt.Fatalf("ValidateContainerSymlinkTarget(%q, %q) failed on safe in-root target: %v", entrySlash, target, err)
		}
	})
}

func TestWriteVerifiedOCIBlobRejectsNegativeAndMismatchedSizes(t *testing.T) {
	ctx := context.Background()
	s, _ := newTestStore(t, PullNever, cutTransport(t))

	payload := []byte("verified-oci-blob-payload")
	want := oci.SHA256Bytes(payload)

	// 1. Negative wantSize fails before calling open().
	opened := false
	if err := s.writeVerifiedOCIBlob(ctx, want, -1, func() (io.ReadCloser, error) {
		opened = true
		return io.NopCloser(bytes.NewReader(payload)), nil
	}); err == nil {
		t.Fatal("writeVerifiedOCIBlob accepted negative wantSize on absent blob")
	}
	if opened {
		t.Fatal("writeVerifiedOCIBlob opened stream despite negative wantSize")
	}

	// 2. Streaming length shorter or longer than wantSize fails without publishing the blob.
	for _, badSize := range []int64{int64(len(payload)) - 1, int64(len(payload)) + 1, 0} {
		if err := s.writeVerifiedOCIBlob(ctx, want, badSize, func() (io.ReadCloser, error) {
			return io.NopCloser(bytes.NewReader(payload)), nil
		}); err == nil {
			t.Fatalf("writeVerifiedOCIBlob accepted mismatched wantSize %d for %d-byte stream", badSize, len(payload))
		}
	}

	// 3. Exact wantSize succeeds and publishes the blob.
	if err := s.writeVerifiedOCIBlob(ctx, want, int64(len(payload)), func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(payload)), nil
	}); err != nil {
		t.Fatalf("writeVerifiedOCIBlob failed on exact size: %v", err)
	}

	// 4. Already-retained blob still rejects negative or mismatched wantSize and accepts exact size.
	for _, badRetainedSize := range []int64{-1, int64(len(payload)) - 1, int64(len(payload)) + 1} {
		if err := s.writeVerifiedOCIBlob(ctx, want, badRetainedSize, func() (io.ReadCloser, error) {
			return nil, errors.New("unexpected open on retained blob")
		}); err == nil {
			t.Fatalf("writeVerifiedOCIBlob accepted wantSize %d against retained %d-byte blob", badRetainedSize, len(payload))
		}
	}
	if err := s.writeVerifiedOCIBlob(ctx, want, int64(len(payload)), func() (io.ReadCloser, error) {
		return nil, errors.New("unexpected open on retained blob")
	}); err != nil {
		t.Fatalf("writeVerifiedOCIBlob rejected exact wantSize on retained blob: %v", err)
	}
}

type fakeDomainAuthError struct {
	detail string
}

func (e *fakeDomainAuthError) Error() string        { return "ocifs: auth helper failed: " + e.detail }
func (e *fakeDomainAuthError) Is(target error) bool { return e != nil && target == oci.ErrAuth }

type fakeUnwrapAuthError struct {
	vault string
	err   error
}

func (e *fakeUnwrapAuthError) Error() string {
	if e == nil {
		return string(oci.ErrAuth)
	}
	return "vault " + e.vault + ": " + e.err.Error()
}

func (e *fakeUnwrapAuthError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.err
}

type outerUnwrapAuthError struct {
	service string
	err     error
}

func (e *outerUnwrapAuthError) Error() string { return "service " + e.service + ": " + e.err.Error() }
func (e *outerUnwrapAuthError) Unwrap() error { return e.err }

func TestWrapRegistryErrorAuthPassThroughAndUntypedLeafExclusion(t *testing.T) {
	// 1. Domain auth errors (even wrapped in *url.Error / fmt.Errorf and carrying URLs in detail)
	//    pass through WrapRegistryError untouched without matching ErrRegistry.
	authErr := &fakeDomainAuthError{detail: "stderr https://user:secret@vault.local/v1"}
	for _, in := range []error{
		oci.ErrAuth,
		authErr,
		fmt.Errorf("failed to resolve keychain: %w", authErr),
		&url.Error{
			Op:  "Get",
			URL: "https://reg.example.com/v2/team/app/manifests/v1",
			Err: fmt.Errorf("resolving auth: %w", authErr),
		},
	} {
		out := WrapRegistryError(in)
		if !errors.Is(out, oci.ErrAuth) {
			t.Fatalf("WrapRegistryError(%T) = %T (%v), lost ErrAuth", in, out, out)
		}
		if errors.Is(out, ErrRegistry) {
			t.Fatalf("WrapRegistryError(%T) = %T (%v), falsely matched ErrRegistry", in, out, out)
		}
		if in != oci.ErrAuth {
			var gotAE *fakeDomainAuthError
			if !errors.As(out, &gotAE) || gotAE != authErr {
				t.Fatalf("WrapRegistryError(%T) = %T, want exact *fakeDomainAuthError", in, out)
			}
		}
	}

	// Caller Keychain domain structs wrapping oci.ErrAuth via Unwrap() error (without Is)
	// are also preserved intact across ExtractAuthError, WrapRegistryError, WrapArtifactCause,
	// and IsRegistryVerificationError across all transport/store/multi-error wrapper shapes.
	unwrapAuth := &fakeUnwrapAuthError{
		vault: "prod",
		err:   fmt.Errorf("error verifying vault lease: %w", oci.ErrAuth),
	}
	for _, in := range []error{
		unwrapAuth,
		fmt.Errorf("failed to resolve keychain: %w", unwrapAuth),
		&url.Error{
			Op:  "Get",
			URL: "https://user:secret-pw@reg.example.com/v2/team/app/manifests/v1",
			Err: fmt.Errorf("resolving auth: %w", unwrapAuth),
		},
		errors.Join(io.EOF, unwrapAuth),
		sliceMultiStoreErr{io.EOF, unwrapAuth},
		&RegistryError{Method: http.MethodGet, URL: "https://reg.example.com/v2/", Err: unwrapAuth},
		&ArtifactError{Kind: ArtifactInvalidManifest, Err: unwrapAuth},
		&StoreError{Kind: StoreBookkeepingIO, Err: unwrapAuth},
	} {
		extracted, ok := ExtractAuthError(in)
		var gotUnwrap *fakeUnwrapAuthError
		if !ok || !errors.Is(extracted, oci.ErrAuth) || !errors.As(extracted, &gotUnwrap) || gotUnwrap != unwrapAuth || gotUnwrap.vault != "prod" {
			t.Fatalf("ExtractAuthError(%T) = (%T, %v), want exact *fakeUnwrapAuthError(prod)", in, extracted, ok)
		}
		wReg := WrapRegistryError(in)
		gotUnwrap = nil
		if !errors.Is(wReg, oci.ErrAuth) || errors.Is(wReg, ErrRegistry) || !errors.As(wReg, &gotUnwrap) || gotUnwrap != unwrapAuth {
			t.Fatalf("WrapRegistryError(%T) = %T (%v), want exact *fakeUnwrapAuthError", in, wReg, wReg)
		}
		wArt := WrapArtifactCause(ArtifactInvalidManifest, "manifest.json", oci.Digest{}, in)
		gotUnwrap = nil
		if !errors.Is(wArt, oci.ErrAuth) || errors.Is(wArt, ErrArtifactFormat) || !errors.As(wArt, &gotUnwrap) || gotUnwrap != unwrapAuth {
			t.Fatalf("WrapArtifactCause(%T) = %T (%v), want exact *fakeUnwrapAuthError", in, wArt, wArt)
		}
		if IsRegistryVerificationError(in) {
			t.Fatalf("IsRegistryVerificationError(%T) = true on Unwrap()-based auth error", in)
		}
	}

	nestedCallerAuth := &outerUnwrapAuthError{service: "ingestor", err: unwrapAuth}
	if extracted, ok := ExtractAuthError(fmt.Errorf("outer: %w", nestedCallerAuth)); !ok || extracted != nestedCallerAuth {
		t.Fatalf("ExtractAuthError(nested caller auth) = (%T, %v), want outermost caller struct", extracted, ok)
	}

	// 2. Preserved stdlib/domain transport causes remain reachable via Unwrap().
	for _, preserved := range []error{
		context.Canceled,
		context.DeadlineExceeded,
		ErrUnexpectedHTTPStatus,
		&os.PathError{Op: "open", Path: "/etc/ssl/cert.pem", Err: syscall.ENOENT},
		&net.DNSError{Err: "no such host", Name: "reg.example.com"},
		fakeTimeoutNetError{},
		&tls.CertificateVerificationError{Err: x509.UnknownAuthorityError{}},
		x509.CertificateInvalidError{},
		x509.UnknownAuthorityError{},
		x509.HostnameError{Certificate: &x509.Certificate{}, Host: "reg.example.com"},
		x509.SystemRootsError{},
		io.EOF,
		io.ErrUnexpectedEOF,
		io.ErrClosedPipe,
		net.ErrClosed,
		http.ErrSchemeMismatch,
		http.ErrServerClosed,
	} {
		if !isPreservedRegistryCause(preserved) {
			t.Fatalf("isPreservedRegistryCause(%T) = false, want true", preserved)
		}
		if preserved == context.Canceled || preserved == context.DeadlineExceeded {
			continue
		}
		wrapped := WrapRegistryError(&url.Error{
			Op:  "Get",
			URL: "https://reg.example.com/v2/",
			Err: preserved,
		})
		var re *RegistryError
		if !errors.As(wrapped, &re) || re.Unwrap() != preserved {
			t.Fatalf("WrapRegistryError(url.Error{%T}) Unwrap() = %T (%v), want %T", preserved, re.Unwrap(), re.Unwrap(), preserved)
		}
	}

	if isPreservedRegistryCause(nil) {
		t.Fatal("isPreservedRegistryCause(nil) = true, want false")
	}
	if isPreservedRegistryCause(&url.Error{Op: "parse", URL: "https://bad"}) {
		t.Fatal("isPreservedRegistryCause(*url.Error) = true, want false")
	}

	// 3. Untyped third-party leaves (*errors.errorString, *fmt.wrapError) and encoding/json
	//    errors (*json.SyntaxError, *json.UnmarshalTypeError) are NEVER chained into Unwrap().
	var jsonTarget struct{ Tags []string }
	syntaxErr := json.Unmarshal([]byte("{not-json"), &jsonTarget)
	typeErr := json.Unmarshal([]byte(`{"Tags":"not-an-array"}`), &jsonTarget)
	if syntaxErr == nil || typeErr == nil {
		t.Fatal("expected json syntax and unmarshal type errors")
	}

	for _, untyped := range []error{
		syntaxErr,
		typeErr,
		fmt.Errorf("failed to decode tags: %w", syntaxErr),
		errors.New("manifest digest: \"sha256:aa\" does not match requested digest: \"sha256:bb\""),
		errors.New("cannot parse empty hash: \"\""),
		fmt.Errorf("ggcr wrapper around eof: %w", io.ErrUnexpectedEOF),
		&url.Error{
			Op:  "Get",
			URL: "https://reg.example.com/v2/team/app/tags/list",
			Err: syntaxErr,
		},
	} {
		out := WrapRegistryError(untyped)
		var re *RegistryError
		if !errors.As(out, &re) || !errors.Is(out, ErrRegistry) {
			t.Fatalf("WrapRegistryError(%T) = %T (%v), want *RegistryError", untyped, out, out)
		}
		if re.Unwrap() != nil {
			t.Fatalf("WrapRegistryError(%T) leaked non-nil Unwrap() = %T (%v)", untyped, re.Unwrap(), re.Unwrap())
		}
	}

	// Wrapped context cancellation inside *fmt.wrapError strips *fmt.wrapError while preserving context.Canceled.
	wCtx := WrapRegistryError(fmt.Errorf("ggcr wrapped cancel: %w", context.Canceled))
	var ctxRE *RegistryError
	if !errors.As(wCtx, &ctxRE) || ctxRE.Unwrap() != context.Canceled {
		t.Fatalf("WrapRegistryError(fmt.Errorf(context.Canceled)) Unwrap() = %T (%v), want exact context.Canceled", ctxRE.Unwrap(), ctxRE.Unwrap())
	}

	// 4. Outer *url.Error and outer untyped %w wrappers around an existing *RegistryError:
	//    - &url.Error{Op: "Patch", URL: "https://pushuser:pushsecret@...", Err: innerRE} wraps into
	//      *RegistryError{Method: "PATCH", URL: redacted, Err: innerRE} with 0 *url.Error in chain.
	//    - fmt.Errorf("outer ggcr: %w", innerRE) strips the outer untyped wrapper and returns innerRE directly.
	innerRE := &RegistryError{
		Method:     "GET",
		URL:        "https://srcuser:xxxxx@src.example.com/v2/team/app/blobs/sha256:aa",
		StatusCode: http.StatusBadGateway,
	}
	for _, wrappedPatch := range []error{
		&url.Error{
			Op:  "Patch",
			URL: "https://pushuser:pushsecret@upload.example.com/v2/blobs/uploads/1",
			Err: innerRE,
		},
		&url.Error{
			Op:  "Patch",
			URL: "https://pushuser:pushsecret@upload.example.com/v2/blobs/uploads/1",
			Err: fmt.Errorf("chunk upload stream: %w", innerRE),
		},
	} {
		gotPatch := WrapRegistryError(wrappedPatch)
		var patchRE *RegistryError
		if !errors.As(gotPatch, &patchRE) || !errors.Is(gotPatch, ErrRegistry) {
			t.Fatalf("WrapRegistryError(url.Error{Patch, innerRE}) = %T (%v), want *RegistryError", gotPatch, gotPatch)
		}
		if patchRE.Method != "PATCH" || patchRE.URL != "https://pushuser:xxxxx@upload.example.com/v2/blobs/uploads/1" {
			t.Fatalf("patchRE Method/URL = %q / %q, want PATCH / redacted upload URL", patchRE.Method, patchRE.URL)
		}
		if strings.Contains(gotPatch.Error(), "pushsecret") {
			t.Fatalf("gotPatch leaked pushsecret: %q", gotPatch.Error())
		}
		var ue *url.Error
		if errors.As(gotPatch, &ue) {
			t.Fatalf("gotPatch retained *url.Error in chain: %v", ue)
		}
		if !errors.Is(gotPatch, innerRE) || patchRE.Unwrap() != innerRE {
			t.Fatalf("patchRE.Unwrap() = %T (%v), want exact innerRE", patchRE.Unwrap(), patchRE.Unwrap())
		}
	}

	gotOuterFmt := WrapRegistryError(fmt.Errorf("outer ggcr: %w", innerRE))
	if gotOuterFmt != innerRE {
		t.Fatalf("WrapRegistryError(fmt.Errorf(innerRE)) = %T (%v), want exact innerRE", gotOuterFmt, gotOuterFmt)
	}

	innerRECancel := &RegistryError{
		Method: "GET",
		URL:    "https://src.example.com/v2/",
		Err:    context.Canceled,
	}
	if got := WrapRegistryError(fmt.Errorf("outer ggcr: %w", innerRECancel)); got != innerRECancel {
		t.Fatalf("WrapRegistryError(fmt.Errorf(innerRECancel)) = %T (%v), want exact innerRECancel", got, got)
	}

	// If an outer multi-error joins a non-context *RegistryError with context.Canceled,
	// context.Canceled is attached while preserving existing *RegistryError coordinates.
	for _, joinedIn := range []error{
		errors.Join(innerRE, context.Canceled),
		errors.Join(fmt.Errorf("outer ggcr: %w", innerRE), context.Canceled),
	} {
		gotJoinedCancel := WrapRegistryError(joinedIn)
		var joinedRE *RegistryError
		if !errors.As(gotJoinedCancel, &joinedRE) || !errors.Is(gotJoinedCancel, ErrRegistry) || !errors.Is(gotJoinedCancel, context.Canceled) {
			t.Fatalf("WrapRegistryError(Join(innerRE, context.Canceled)) = %v, want *RegistryError + context.Canceled", gotJoinedCancel)
		}
		if joinedRE.Method != innerRE.Method || joinedRE.URL != innerRE.URL || joinedRE.StatusCode != innerRE.StatusCode || joinedRE.Unwrap() != context.Canceled {
			t.Fatalf("WrapRegistryError(Join(innerRE, context.Canceled)) fields = %+v (unwrap=%v), want preserved coordinates + context.Canceled", joinedRE, joinedRE.Unwrap())
		}
	}

	if got := WrapRegistryError(errors.Join(oci.ErrAuth, io.EOF)); got != oci.ErrAuth {
		t.Fatalf("WrapRegistryError(Join(ErrAuth, EOF)) = %T (%v), want exact oci.ErrAuth", got, got)
	}

	gotForeignCancel := WrapRegistryError(errors.Join(
		fmt.Errorf("GET https://cdnuser:foreign-cancel-pw@cdn.example.com/blobs/1: unexpected status 502 Bad"),
		context.Canceled,
	))
	var fcRE *RegistryError
	if !errors.As(gotForeignCancel, &fcRE) || fcRE.StatusCode != http.StatusBadGateway || fcRE.Unwrap() != context.Canceled || strings.Contains(gotForeignCancel.Error(), "foreign-cancel-pw") {
		t.Fatalf("WrapRegistryError(Join(foreignStatus, Canceled)) = %+v (%v), want 502 wrapping context.Canceled", fcRE, gotForeignCancel)
	}
	// A preserved outer type carrying a nested *url.Error anywhere in its unwrap tree is rejected by isPreservedRegistryCause.
	nestedOpUE := &net.OpError{
		Op:  "read",
		Net: "tcp",
		Err: &url.Error{Op: "Get", URL: "https://u:nested-op-secret@reg.example.com/v2/", Err: io.EOF},
	}
	if isPreservedRegistryCause(nestedOpUE) {
		t.Fatal("isPreservedRegistryCause accepted *net.OpError wrapping *url.Error")
	}
	wNestedOp := WrapRegistryError(nestedOpUE)
	var ue *url.Error
	if errors.As(wNestedOp, &ue) || strings.Contains(wNestedOp.Error(), "nested-op-secret") {
		t.Fatalf("WrapRegistryError(nestedOpUE) leaked *url.Error or password: %v", wNestedOp)
	}
}

type customAsURLError struct {
	msg    string
	target *url.Error
}

func (e customAsURLError) Error() string { return e.msg }

func (e customAsURLError) As(target any) bool {
	p, ok := target.(**url.Error)
	if !ok {
		return false
	}
	*p = e.target
	return true
}

func TestRegistryErrorExhaustiveRedactionAndVerificationBranches(t *testing.T) {
	// 1. IsRegistryVerificationError closed (<==>) matrix across all refusal and match arms.
	for _, tc := range []struct {
		name string
		err  error
		want bool
	}{
		{name: "nil", err: nil, want: false},
		{name: "context-canceled", err: context.Canceled, want: false},
		{name: "context-deadline", err: fmt.Errorf("wrap: %w", context.DeadlineExceeded), want: false},
		{name: "auth-error-content-length-text", err: &fakeDomainAuthError{detail: "helper proxy: Content-Length header 5 does not match expected size 9"}, want: false},
		{name: "wrapped-auth-error-verifying-text", err: fmt.Errorf("resolving keychain: %w", &fakeDomainAuthError{detail: "error verifying vault token"}), want: false},
		{name: "joined-auth-and-manifest-limit", err: errors.Join(oci.ErrAuth, errors.New(ggcrDefaultManifestLimitError)), want: false},
		{name: "ggcr-transport-error", err: &ggcr_transport.Error{StatusCode: http.StatusOK}, want: false},
		{name: "url-error", err: &url.Error{Op: "Get", URL: "https://host/v2/", Err: errors.New("error verifying sha256:aa")}, want: false},
		{name: "error-verifying-prefix", err: errors.New("error verifying sha256:aa: got sha256:bb"), want: true},
		{name: "manifest-digest-mismatch", err: errors.New(`manifest digest: "sha256:aa" does not match requested digest: "sha256:bb"`), want: true},
		{name: "content-length-mismatch", err: errors.New("GET https://host/v2/blobs/1: Content-Length header 5 does not match expected size 9"), want: true},
		{name: "manifest-byte-limit", err: errors.New(ggcrDefaultManifestLimitError), want: true},
		{name: "multi-error-short-circuit-after-first-match", err: errors.Join(errors.New(ggcrDefaultManifestLimitError), errors.New("trailing sibling")), want: true},
		{name: "non-verification-leaf", err: errors.New("unexpected end of JSON input"), want: false},
	} {
		if got := IsRegistryVerificationError(tc.err); got != tc.want {
			t.Fatalf("%s: IsRegistryVerificationError(%v) = %v, want %v", tc.name, tc.err, got, tc.want)
		}
	}

	// 2. Edge branches in selectURLError, unwrapURLErrorCausePruned, classifyRegistryProtocolLeaf, redactHTTPURL, and redactRawHTTPURL.
	// Custom As(*url.Error) without Unwrap(): HTTP *url.Error hits selectURLError's errors.As fallback.
	wAsHTTP := WrapRegistryError(customAsURLError{
		msg:    "custom transport failure",
		target: &url.Error{Op: "Head", URL: "https://user:as-secret@host.example/v2/", Err: io.EOF},
	})
	var re *RegistryError
	if !errors.As(wAsHTTP, &re) || re.Method != "HEAD" || re.URL != "https://user:xxxxx@host.example/v2/" || re.Unwrap() != io.EOF {
		t.Fatalf("WrapRegistryError(customAsURLError HTTP) = %+v (%v)", re, wAsHTTP)
	}

	// Custom As(*url.Error) with Op:"parse" skips selectURLError and classifies via classifyRegistryProtocolLeaf
	// across empty URL, nil *url.Error, and credentialed URL.
	for _, tc := range []struct {
		target   *url.Error
		wantText string
	}{
		{
			target:   &url.Error{Op: "parse", URL: "", Err: errors.New("empty url")},
			wantText: "ocifs: registry: invalid registry URL: empty url",
		},
		{
			target:   nil,
			wantText: string(ErrRegistry),
		},
		{
			target:   &url.Error{Op: "parse", URL: "https://user:as-parse-secret@host:badport/v2/", Err: errors.New(`invalid port ":badport" after host`)},
			wantText: "ocifs: registry: invalid registry URL: invalid port after host",
		},
		{
			target:   &url.Error{Op: "parse", URL: "https://user:as-parse-secret@host:badport/v2/", Err: errors.New("Authorization Bearer as-parse-secret")},
			wantText: "ocifs: registry: invalid registry URL",
		},
	} {
		wAsParse := WrapRegistryError(customAsURLError{
			msg:    `parsing "https://user:as-parse-secret@host:badport/v2/"`,
			target: tc.target,
		})
		if !errors.As(wAsParse, &re) || re.Unwrap() != nil || strings.Contains(wAsParse.Error(), "as-parse-secret") || wAsParse.Error() != tc.wantText {
			t.Fatalf("WrapRegistryError(customAsURLError parse %+v) = %+v (%q), want %q", tc.target, re, wAsParse.Error(), tc.wantText)
		}
	}

	// Empty Op on *url.Error with context cancellation hits selectURLError's second ctxCause loop.
	wEmptyOpCancel := WrapRegistryError(&url.Error{
		Op:  "",
		URL: "https://user:emptyop-secret@host.example/v2/",
		Err: context.Canceled,
	})
	if !errors.As(wEmptyOpCancel, &re) || re.Method != "" || re.URL != "https://user:xxxxx@host.example/v2/" || !errors.Is(wEmptyOpCancel, context.Canceled) {
		t.Fatalf("WrapRegistryError(empty Op Canceled) = %+v (%v)", re, wEmptyOpCancel)
	}

	// Nested *url.Error peels all *url.Error layers in unwrapURLErrorCause.
	wNestedURL := WrapRegistryError(&url.Error{
		Op:  "Get",
		URL: "https://user:outer-secret@host.example/v2/",
		Err: &url.Error{
			Op:  "Get",
			URL: "https://user:inner-secret@host.example/v2/blob",
			Err: io.ErrUnexpectedEOF,
		},
	})
	var leakedUE *url.Error
	if !errors.As(wNestedURL, &re) || errors.As(wNestedURL, &leakedUE) || re.Unwrap() != io.ErrUnexpectedEOF || strings.Contains(wNestedURL.Error(), "secret") {
		t.Fatalf("WrapRegistryError(nested *url.Error) = %+v (unwrap=%v)", re, re.Unwrap())
	}

	// Nil Request.URL on *ggcr_transport.Error, hostless https:///v2/, and whitespace-only raw URL.
	wNilReqURL := WrapRegistryError(&ggcr_transport.Error{
		StatusCode: http.StatusBadGateway,
		Request:    &http.Request{Method: http.MethodGet, URL: nil},
	})
	if !errors.As(wNilReqURL, &re) || re.Method != "GET" || re.URL != "" || re.StatusCode != http.StatusBadGateway {
		t.Fatalf("WrapRegistryError(nil Request.URL) = %+v", re)
	}
	for _, rawEmptyURL := range []string{"https:///v2/no-host", "   "} {
		wHostless := WrapRegistryError(&url.Error{Op: "Get", URL: rawEmptyURL, Err: io.EOF})
		if !errors.As(wHostless, &re) || re.URL != "" || re.Unwrap() != io.EOF {
			t.Fatalf("WrapRegistryError(URL=%q) = %+v", rawEmptyURL, re)
		}
	}
}

type nonComparableSliceStoreErr struct {
	msg   string
	items []string
}

func (e nonComparableSliceStoreErr) Error() string {
	return e.msg + ":" + strings.Join(e.items, ",")
}

type interfaceFieldValueStoreErr struct {
	inner error
}

func (e interfaceFieldValueStoreErr) Error() string {
	if e.inner == nil {
		return "empty"
	}
	return e.inner.Error()
}

func TestContextErrAndWrapRegistryErrorContextWithCustomCauses(t *testing.T) {
	const errCustomCancel Error = "caller custom cancel cause"
	const errOtherLeaf Error = "unrelated leaf failure"

	nonCompA := nonComparableSliceStoreErr{msg: "noncomp", items: []string{"alpha", "beta"}}
	nonCompSame := nonComparableSliceStoreErr{msg: "noncomp", items: []string{"alpha", "beta"}}
	nonCompDiff := nonComparableSliceStoreErr{msg: "noncomp", items: []string{"alpha", "gamma"}}
	ifaceNonCompA := interfaceFieldValueStoreErr{inner: nonCompA}
	ifaceNonCompSame := interfaceFieldValueStoreErr{inner: nonCompSame}
	ifaceNonCompDiff := interfaceFieldValueStoreErr{inner: nonCompDiff}

	// 1. sameErrorNode & errorTreeContains totality and panic-safety on non-comparable structs.
	if !sameErrorNode(nil, nil) || sameErrorNode(nil, errCustomCancel) || sameErrorNode(errCustomCancel, nil) {
		t.Fatal("sameErrorNode nil matrix failed")
	}
	if sameErrorNode(errCustomCancel, io.EOF) || sameErrorNode(errCustomCancel, errOtherLeaf) || !sameErrorNode(errCustomCancel, errCustomCancel) {
		t.Fatal("sameErrorNode comparable matrix failed")
	}
	if !sameErrorNode(nonCompA, nonCompSame) || sameErrorNode(nonCompA, nonCompDiff) {
		t.Fatal("sameErrorNode non-comparable slice struct matrix failed")
	}
	if !sameErrorNode(ifaceNonCompA, ifaceNonCompSame) || sameErrorNode(ifaceNonCompA, ifaceNonCompDiff) {
		t.Fatal("sameErrorNode interface-wrapping non-comparable struct matrix failed")
	}
	if errorTreeContains(nil, nonCompA) || errorTreeContains(nonCompA, nil) || errorTreeContains(nil, nil) {
		t.Fatal("errorTreeContains nil guard failed")
	}
	joinedNonComp := errors.Join(errOtherLeaf, fmt.Errorf("nested: %w", nonCompA))
	if !errorTreeContains(joinedNonComp, nonCompSame) || errorTreeContains(joinedNonComp, nonCompDiff) {
		t.Fatal("errorTreeContains tree traversal failed")
	}

	// 2. ContextErr across nil/active/canceled/timed-out contexts and unrelated errors.
	canceledCustomCtx, cancelCustom := context.WithCancelCause(context.Background())
	cancelCustom(nonCompA)
	if ContextErr(nil, nil) != nil || ContextErr(canceledCustomCtx, nil) != nil {
		t.Fatal("ContextErr(_, nil) != nil")
	}
	if got := ContextErr(nil, fmt.Errorf("w: %w", context.Canceled)); got != context.Canceled {
		t.Fatalf("ContextErr(nil, Canceled) = %v, want context.Canceled", got)
	}
	if got := ContextErr(canceledCustomCtx, fmt.Errorf("w: %w", context.DeadlineExceeded)); got != context.DeadlineExceeded {
		t.Fatalf("ContextErr(canceledCtx, DeadlineExceeded) = %v, want context.DeadlineExceeded", got)
	}
	if got := ContextErr(nil, nonCompA); got != nil {
		t.Fatalf("ContextErr(nil, nonCompA) = %v, want nil", got)
	}
	if got := ContextErr(context.Background(), nonCompA); got != nil {
		t.Fatalf("ContextErr(active, nonCompA) = %v, want nil", got)
	}
	if got := ContextErr(canceledCustomCtx, errOtherLeaf); got != nil {
		t.Fatalf("ContextErr(canceledCustomCtx, unrelated) = %v, want nil", got)
	}
	if got := ContextErr(canceledCustomCtx, joinedNonComp); got != context.Canceled {
		t.Fatalf("ContextErr(canceledCustomCtx, joinedNonComp) = %v, want context.Canceled", got)
	}

	timedOutCtx, cancelTimeout := context.WithTimeoutCause(context.Background(), -1, ifaceNonCompA)
	defer cancelTimeout()
	if got := ContextErr(timedOutCtx, fmt.Errorf("transport: %w", ifaceNonCompSame)); got != context.DeadlineExceeded {
		t.Fatalf("ContextErr(timedOutCtx, ifaceNonCompSame) = %v, want context.DeadlineExceeded", got)
	}
	if got := ContextErr(timedOutCtx, errOtherLeaf); got != nil {
		t.Fatalf("ContextErr(timedOutCtx, unrelated) = %v, want nil", got)
	}

	// 3. WrapRegistryErrorContext across bare custom causes, domain-sentinel cancel causes
	//    (ErrNotFound, oci.ErrAuth), non-comparable causes, and pingParallel multierrs.
	for _, cause := range []error{
		errCustomCancel,
		nonCompA,
		ifaceNonCompA,
		ErrNotFound,
		oci.ErrAuth,
		&RegistryError{StatusCode: http.StatusNotFound},
	} {
		cctx, cancel := context.WithCancelCause(context.Background())
		cancel(cause)

		if got := WrapRegistryErrorContext(cctx, cause); got != context.Canceled {
			t.Fatalf("WrapRegistryErrorContext(bare %T) = %T (%v), want bare context.Canceled", cause, got, got)
		}

		uErr := &url.Error{
			Op:  "Get",
			URL: "https://alice:secret-pw@registry.example.com/v2/x/manifests/v1",
			Err: cause,
		}
		gotURL := WrapRegistryErrorContext(cctx, uErr)
		var re *RegistryError
		if !errors.As(gotURL, &re) || !errors.Is(gotURL, ErrRegistry) || !errors.Is(gotURL, context.Canceled) {
			t.Fatalf("WrapRegistryErrorContext(url.Error{%T}) = %T (%v), want *RegistryError wrapping context.Canceled", cause, gotURL, gotURL)
		}
		if re.Method != "GET" || re.URL != "https://alice:xxxxx@registry.example.com/v2/x/manifests/v1" || re.Unwrap() != context.Canceled {
			t.Fatalf("WrapRegistryErrorContext(url.Error{%T}) fields = %+v", cause, re)
		}
		if errors.Is(gotURL, ErrNotFound) {
			t.Fatalf("WrapRegistryErrorContext(cancel(%T)) falsely matched ErrNotFound: %v", cause, gotURL)
		}
		if errors.Is(gotURL, oci.ErrAuth) {
			t.Fatalf("WrapRegistryErrorContext(cancel(%T)) falsely matched oci.ErrAuth: %v", cause, gotURL)
		}
		if strings.Contains(gotURL.Error(), "secret-pw") {
			t.Fatalf("WrapRegistryErrorContext leaked password: %q", gotURL.Error())
		}

		// pingParallel multierr selects the *url.Error carrying context.Cause(ctx),
		// even when the earlier https attempt failed with a net.Error or io.EOF.
		pingJoined := errors.Join(
			&url.Error{Op: "Get", URL: "https://127.0.0.1:5000/v2/", Err: &net.OpError{Op: "dial", Net: "tcp", Err: fakeTimeoutNetError{}}},
			&url.Error{Op: "Get", URL: "http://127.0.0.1:5000/v2/", Err: cause},
		)
		gotPing := WrapRegistryErrorContext(cctx, pingJoined)
		if !errors.As(gotPing, &re) || re.Method != "GET" || re.URL != "http://127.0.0.1:5000/v2/" || re.Unwrap() != context.Canceled {
			t.Fatalf("WrapRegistryErrorContext(pingJoined %T) = %+v", cause, re)
		}
		pingEmptyOp := errors.Join(
			&url.Error{Op: "Get", URL: "https://127.0.0.1:5000/v2/", Err: io.EOF},
			&url.Error{Op: "", URL: "http://127.0.0.1:5000/v2/", Err: cause},
		)
		gotPingEmptyOp := WrapRegistryErrorContext(cctx, pingEmptyOp)
		if !errors.As(gotPingEmptyOp, &re) || re.Method != "" || re.URL != "http://127.0.0.1:5000/v2/" || re.Unwrap() != context.Canceled {
			t.Fatalf("WrapRegistryErrorContext(pingEmptyOp %T) = %+v", cause, re)
		}
	}

	// Unrelated auth error while ctx was canceled with a different cause still passes through as auth error.
	if got := WrapRegistryErrorContext(canceledCustomCtx, oci.ErrAuth); got != oci.ErrAuth {
		t.Fatalf("WrapRegistryErrorContext(unrelated ErrAuth) = %v, want oci.ErrAuth", got)
	}

	// 4. WrapRegistryReadCloserContext maps custom causes on mid-stream Read and Close.
	rcBare := WrapRegistryReadCloserContext(canceledCustomCtx, errReadCloser{err: nonCompSame})
	var buf [8]byte
	if _, rerr := rcBare.Read(buf[:]); rerr != context.Canceled {
		t.Fatalf("WrapRegistryReadCloserContext.Read(bare cause) = %T (%v), want context.Canceled", rerr, rerr)
	}
	rcClosed := WrapRegistryReadCloserContext(timedOutCtx, closeErrReadCloser{closeErr: ifaceNonCompSame})
	if cerr := rcClosed.Close(); cerr != context.DeadlineExceeded {
		t.Fatalf("WrapRegistryReadCloserContext.Close(bare cause) = %T (%v), want context.DeadlineExceeded", cerr, cerr)
	}

	// 5. IsRegistryVerificationErrorContext excludes verification-shaped cancel causes only when matching context.Cause(ctx).
	fakeVerifyCause := errors.New("error verifying fake cancel cause")
	verifyCancelCtx, cancelVerify := context.WithCancelCause(context.Background())
	cancelVerify(fakeVerifyCause)
	if IsRegistryVerificationErrorContext(verifyCancelCtx, fmt.Errorf("stream aborted: %w", fakeVerifyCause)) {
		t.Fatal("IsRegistryVerificationErrorContext misclassified context.Cause(ctx) as payload verification failure")
	}
	if !IsRegistryVerificationErrorContext(canceledCustomCtx, errors.New("error verifying sha256:aa: got sha256:bb")) {
		t.Fatal("IsRegistryVerificationErrorContext rejected genuine verification failure under unrelated canceled ctx")
	}
}

type closeErrReadCloser struct {
	closeErr error
}

func (c closeErrReadCloser) Read([]byte) (int, error) { return 0, io.EOF }
func (c closeErrReadCloser) Close() error             { return c.closeErr }

type nonMatchingAsStoreErr struct {
	msg string
}

func (e nonMatchingAsStoreErr) Error() string { return e.msg }
func (e nonMatchingAsStoreErr) As(any) bool   { return false }

func TestContextErrPrecedenceAndStopCauseSubtreePruning(t *testing.T) {
	siblingReqURL, err := url.Parse("https://sibuser:sibsecret@other.internal/v2/sibling/manifests/v1")
	if err != nil {
		t.Fatal(err)
	}
	siblingGGCR404 := &ggcr_transport.Error{
		StatusCode: http.StatusNotFound,
		Request:    &http.Request{Method: http.MethodHead, URL: siblingReqURL},
		Errors: []ggcr_transport.Diagnostic{
			{Code: ggcr_transport.ManifestUnknownErrorCode, Message: "sibling 404 body"},
		},
	}
	siblingRE404 := &RegistryError{
		Method:     http.MethodGet,
		URL:        "https://other.internal/v2/sibling/manifests/v1",
		StatusCode: http.StatusNotFound,
		Codes:      []string{"MANIFEST_UNKNOWN"},
		Err:        context.DeadlineExceeded,
	}
	siblingForeign404 := errors.New("GET https://sibuser:sibsecret@other.example/blobs/1: unexpected status 404 Not Found")
	siblingWebhookUE := &url.Error{
		Op:  "Post",
		URL: "https://hookuser:hooksecret@other.internal/webhook",
		Err: io.EOF,
	}
	siblingCustomAsUE := customAsURLError{
		msg:    "custom sibling url failure",
		target: &url.Error{Op: "Post", URL: "https://other.internal/custom-as", Err: io.EOF},
	}
	siblingAuth := fmt.Errorf("sibling auth: %w", oci.ErrAuth)

	// 1. Single-node asNodeURLError totality on typed-nil *url.Error and non-matching As(any) bool.
	var typedNilUE *url.Error
	if u, ok := asNodeURLError(typedNilUE); ok || u != nil {
		t.Fatalf("asNodeURLError(typedNil *url.Error) = (%v, %v), want (nil, false)", u, ok)
	}
	if u, ok := asNodeURLError(nonMatchingAsStoreErr{msg: "no match"}); ok || u != nil {
		t.Fatalf("asNodeURLError(nonMatchingAsStoreErr) = (%v, %v), want (nil, false)", u, ok)
	}

	// 2. Simultaneous *ggcr_transport.Error{404} + context.Canceled in a multi-error:
	//    short-circuits after first *ggcr_transport.Error and preserves both ErrNotFound and context.Canceled.
	ownReqURL, err := url.Parse("https://alice:ownpw@target.example.com/v2/team/app/manifests/v1")
	if err != nil {
		t.Fatal(err)
	}
	ownTE404 := &ggcr_transport.Error{
		StatusCode: http.StatusNotFound,
		Request:    &http.Request{Method: http.MethodHead, URL: ownReqURL},
	}
	sim404Cancel := WrapRegistryError(errors.Join(ownTE404, context.Canceled))
	var simRE *RegistryError
	if !errors.As(sim404Cancel, &simRE) || simRE.StatusCode != http.StatusNotFound || simRE.Unwrap() != context.Canceled {
		t.Fatalf("WrapRegistryError(Join(ownTE404, Canceled)) = %+v, want 404 unwrapping context.Canceled", simRE)
	}
	if !errors.Is(sim404Cancel, ErrNotFound) || ContextErr(nil, sim404Cancel) != context.Canceled {
		t.Fatalf("simultaneous 404+Canceled classification wrong: %v", sim404Cancel)
	}

	// 3. Opposite-sentinel precedence in ContextErr and WrapRegistryErrorContext:
	//    - WithCancelCause canceled with an error wrapping context.DeadlineExceeded -> context.Canceled
	//    - WithTimeoutCause expired with an error wrapping context.Canceled -> context.DeadlineExceeded
	for _, cancelCause := range []error{
		context.DeadlineExceeded,
		fmt.Errorf("sibling inner timeout: %w", context.DeadlineExceeded),
		siblingRE404,
	} {
		cctx, cancel := context.WithCancelCause(context.Background())
		cancel(cancelCause)

		for _, candidate := range []error{
			cancelCause,
			fmt.Errorf("transport aborted: %w", cancelCause),
			&url.Error{Op: "Get", URL: "https://target.example.com/v2/team/app/manifests/v1", Err: cancelCause},
		} {
			if got := ContextErr(cctx, candidate); got != context.Canceled {
				t.Fatalf("ContextErr(cancel(%T), %T) = %v, want context.Canceled", cancelCause, candidate, got)
			}
			w := WrapRegistryErrorContext(cctx, candidate)
			if !errors.Is(w, context.Canceled) || errors.Is(w, context.DeadlineExceeded) || errors.Is(w, ErrNotFound) {
				t.Fatalf("WrapRegistryErrorContext(cancel(%T), %T) = %T (%v), want context.Canceled without DeadlineExceeded/ErrNotFound", cancelCause, candidate, w, w)
			}
		}
		if bare := WrapRegistryErrorContext(cctx, cancelCause); bare != context.Canceled {
			t.Fatalf("WrapRegistryErrorContext(cancel(%T), bare cause) = %T (%v), want bare context.Canceled", cancelCause, bare, bare)
		}
		if art := WrapArtifactCauseContext(cctx, ArtifactInvalidManifest, "manifest.json", oci.Digest{}, fmt.Errorf("read: %w", cancelCause)); art != context.Canceled {
			t.Fatalf("WrapArtifactCauseContext(cancel(%T)) = %T (%v), want bare context.Canceled", cancelCause, art, art)
		}
	}

	for _, timeoutCause := range []error{
		context.Canceled,
		fmt.Errorf("sibling canceled: %w", context.Canceled),
		&RegistryError{StatusCode: http.StatusNotFound, Err: context.Canceled},
	} {
		tctx, tcancel := context.WithTimeoutCause(context.Background(), -1, timeoutCause)
		for _, candidate := range []error{
			timeoutCause,
			fmt.Errorf("transport aborted: %w", timeoutCause),
			&url.Error{Op: "Get", URL: "https://target.example.com/v2/team/app/manifests/v1", Err: timeoutCause},
		} {
			if got := ContextErr(tctx, candidate); got != context.DeadlineExceeded {
				tcancel()
				t.Fatalf("ContextErr(timeout(%T), %T) = %v, want context.DeadlineExceeded", timeoutCause, candidate, got)
			}
			w := WrapRegistryErrorContext(tctx, candidate)
			if !errors.Is(w, context.DeadlineExceeded) || errors.Is(w, context.Canceled) || errors.Is(w, ErrNotFound) {
				tcancel()
				t.Fatalf("WrapRegistryErrorContext(timeout(%T), %T) = %T (%v), want context.DeadlineExceeded without Canceled/ErrNotFound", timeoutCause, candidate, w, w)
			}
		}
		if bare := WrapRegistryErrorContext(tctx, timeoutCause); bare != context.DeadlineExceeded {
			tcancel()
			t.Fatalf("WrapRegistryErrorContext(timeout(%T), bare cause) = %T (%v), want bare context.DeadlineExceeded", timeoutCause, bare, bare)
		}
		tcancel()
	}

	// Active or nil ctx with an inner child timeout/cancel still falls back to contextCause(err).
	if got := ContextErr(context.Background(), fmt.Errorf("child timeout: %w", context.DeadlineExceeded)); got != context.DeadlineExceeded {
		t.Fatalf("ContextErr(active, child DeadlineExceeded) = %v, want context.DeadlineExceeded", got)
	}
	if got := ContextErr(nil, fmt.Errorf("child cancel: %w", context.Canceled)); got != context.Canceled {
		t.Fatalf("ContextErr(nil, child Canceled) = %v, want context.Canceled", got)
	}

	// 4. errgroup-style sibling causes never leak StatusCode 404, ErrNotFound, oci.ErrAuth,
	//    or sibling URLs/secrets across bare causes, *url.Error wrappers, *net.OpError wrappers,
	//    nested *url.Error wrappers, or untyped fmt.Errorf wrappers.
	for _, siblingCause := range []error{
		siblingGGCR404,
		siblingRE404,
		siblingForeign404,
		siblingWebhookUE,
		siblingCustomAsUE,
		siblingAuth,
	} {
		cctx, cancel := context.WithCancelCause(context.Background())
		cancel(siblingCause)

		if gotBare := WrapRegistryErrorContext(cctx, siblingCause); gotBare != context.Canceled {
			t.Fatalf("WrapRegistryErrorContext(bare %T) = %T (%v), want bare context.Canceled", siblingCause, gotBare, gotBare)
		}

		for _, outerOp := range []string{"Get", "GET"} {
			for _, inner := range []error{
				siblingCause,
				&url.Error{Op: "Get", URL: "https://alice:innerpw@target.example.com/v2/team/app/blobs/1", Err: siblingCause},
				&net.OpError{Op: "read", Net: "tcp", Err: siblingCause},
			} {
				outerUE := &url.Error{
					Op:  outerOp,
					URL: "https://alice:outerpw@target.example.com/v2/team/app/manifests/v1",
					Err: inner,
				}
				got := WrapRegistryErrorContext(cctx, outerUE)
				var re *RegistryError
				if !errors.As(got, &re) || !errors.Is(got, ErrRegistry) {
					t.Fatalf("WrapRegistryErrorContext(outerUE{%s, %T}) = %T (%v), want *RegistryError", outerOp, siblingCause, got, got)
				}
				if re.Method != "GET" || re.URL != "https://alice:xxxxx@target.example.com/v2/team/app/manifests/v1" || re.StatusCode != 0 || len(re.Codes) != 0 || re.Unwrap() != context.Canceled {
					t.Fatalf("WrapRegistryErrorContext(outerUE{%s, %T}) fields = %+v (unwrap=%v)", outerOp, siblingCause, re, re.Unwrap())
				}
				if errors.Is(got, ErrNotFound) || errors.Is(got, oci.ErrAuth) || errors.Is(got, context.DeadlineExceeded) {
					t.Fatalf("WrapRegistryErrorContext(outerUE{%s, %T}) leaked sibling sentinel: %v", outerOp, siblingCause, got)
				}
				text := got.Error()
				for _, banned := range []string{"other.internal", "other.example", "sibsecret", "hooksecret", "outerpw", "innerpw", "404"} {
					if strings.Contains(text, banned) {
						t.Fatalf("WrapRegistryErrorContext(outerUE{%s, %T}) leaked %q in %q", outerOp, siblingCause, banned, text)
					}
				}
			}
		}

		// Direct *RegistryError, nested *RegistryError chains, outer *url.Error{Op: "Patch", Err: innerRE},
		// errors.Join(existingRE, siblingCause), and untyped wrappers carrying siblingCause.
		origCodes := []string{"UNAUTHORIZED"}
		directRE := &RegistryError{
			Method:     http.MethodGet,
			URL:        "https://target.example.com/v2/app/manifests/v1",
			StatusCode: http.StatusUnauthorized,
			Codes:      origCodes,
			Err:        siblingCause,
			detail:     "stale-direct-detail",
		}
		gotDirect := WrapRegistryErrorContext(cctx, directRE)
		origCodes[0] = "MUTATED_AFTER_PRUNE"
		var gotDirectRE *RegistryError
		if !errors.As(gotDirect, &gotDirectRE) || gotDirectRE.Method != http.MethodGet || gotDirectRE.URL != "https://target.example.com/v2/app/manifests/v1" || gotDirectRE.StatusCode != http.StatusUnauthorized || !slices.Equal(gotDirectRE.Codes, []string{"UNAUTHORIZED"}) || gotDirectRE.Unwrap() != context.Canceled {
			t.Fatalf("WrapRegistryErrorContext(directRE{%T}) = %+v (unwrap=%v)", siblingCause, gotDirectRE, gotDirectRE.Unwrap())
		}
		if errors.Is(gotDirect, ErrNotFound) || errors.Is(gotDirect, oci.ErrAuth) || errors.Is(gotDirect, context.DeadlineExceeded) {
			t.Fatalf("WrapRegistryErrorContext(directRE{%T}) leaked sibling sentinel: %v", siblingCause, gotDirect)
		}
		for _, banned := range []string{"other.internal", "other.example", "sibsecret", "hooksecret", "404", "stale-direct-detail"} {
			if strings.Contains(gotDirect.Error(), banned) {
				t.Fatalf("WrapRegistryErrorContext(directRE{%T}) leaked %q in %q", siblingCause, banned, gotDirect.Error())
			}
		}

		innerChainRE := &RegistryError{
			Method: http.MethodGet,
			URL:    "https://src.example.com/v2/base/blobs/sha256:aa",
			Err:    siblingCause,
			detail: "stale-inner-detail",
		}
		for _, chainedIn := range []error{
			&RegistryError{
				Method: http.MethodPatch,
				URL:    "https://dst.example.com/v2/app/blobs/uploads/1",
				Err:    innerChainRE,
				detail: "stale-outer-detail",
			},
			&url.Error{
				Op:  "Patch",
				URL: "https://pushuser:pushpw@dst.example.com/v2/app/blobs/uploads/1",
				Err: innerChainRE,
			},
			&url.Error{
				Op:  "Patch",
				URL: "https://pushuser:pushpw@dst.example.com/v2/app/blobs/uploads/1",
				Err: fmt.Errorf("stream copy: %w", innerChainRE),
			},
		} {
			gotChain := WrapRegistryErrorContext(cctx, chainedIn)
			var outerGot *RegistryError
			if !errors.As(gotChain, &outerGot) || outerGot.Method != http.MethodPatch || !strings.HasSuffix(outerGot.URL, "dst.example.com/v2/app/blobs/uploads/1") {
				t.Fatalf("WrapRegistryErrorContext(chained{%T, %T}) outer = %+v", chainedIn, siblingCause, outerGot)
			}
			innerGot, ok := outerGot.Unwrap().(*RegistryError)
			if !ok || innerGot.Method != http.MethodGet || innerGot.URL != "https://src.example.com/v2/base/blobs/sha256:aa" || innerGot.Unwrap() != context.Canceled {
				t.Fatalf("WrapRegistryErrorContext(chained{%T, %T}) inner = %#v", chainedIn, siblingCause, outerGot.Unwrap())
			}
			if errors.Is(gotChain, ErrNotFound) || errors.Is(gotChain, oci.ErrAuth) || errors.Is(gotChain, context.DeadlineExceeded) {
				t.Fatalf("WrapRegistryErrorContext(chained{%T, %T}) leaked sibling sentinel: %v", chainedIn, siblingCause, gotChain)
			}
			for _, banned := range []string{"other.internal", "other.example", "sibsecret", "hooksecret", "pushpw", "404", "stale-"} {
				if strings.Contains(gotChain.Error(), banned) {
					t.Fatalf("WrapRegistryErrorContext(chained{%T, %T}) leaked %q in %q", chainedIn, siblingCause, banned, gotChain.Error())
				}
			}
		}

		for _, nonURLWrapped := range []error{
			fmt.Errorf("GET stream interrupted: %w", siblingCause),
			fmt.Errorf("outer wrap: %w", &RegistryError{
				Method: http.MethodGet,
				URL:    "https://target.example.com/v2/team/app/manifests/v1",
				Err:    siblingCause,
			}),
			errors.Join(&RegistryError{
				Method: http.MethodGet,
				URL:    "https://target.example.com/v2/team/app/manifests/v1",
			}, siblingCause),
		} {
			got := WrapRegistryErrorContext(cctx, nonURLWrapped)
			var re *RegistryError
			if !errors.As(got, &re) || re.StatusCode != 0 || re.Unwrap() != context.Canceled {
				t.Fatalf("WrapRegistryErrorContext(nonURL{%T}) = %+v (unwrap=%v), want StatusCode=0 Unwrap=context.Canceled", siblingCause, re, re.Unwrap())
			}
			if errors.Is(got, ErrNotFound) || errors.Is(got, oci.ErrAuth) || errors.Is(got, context.DeadlineExceeded) {
				t.Fatalf("WrapRegistryErrorContext(nonURL{%T}) leaked sibling sentinel: %v", siblingCause, got)
			}
			for _, banned := range []string{"other.internal", "other.example", "sibsecret", "hooksecret", "404"} {
				if strings.Contains(got.Error(), banned) {
					t.Fatalf("WrapRegistryErrorContext(nonURL{%T}) leaked %q in %q", siblingCause, banned, got.Error())
				}
			}
		}
	}

	// 5. parseGGCRMethodURLError leaf-exactness on multi-errors, whitespace URL rejection,
	//    and consistency under ordinary context.WithCancel / context.WithTimeout.
	for _, multi404 := range []error{
		errors.Join(
			errors.New("GET https://reg.example.com/v2/blobs/1: stream reset"),
			errors.New("GET https://cdnuser:pw@cdn.example.com/blobs/1: unexpected status 404 Not Found"),
		),
		sliceMultiStoreErr{
			errors.New("GET https://reg.example.com/v2/blobs/1: stream reset"),
			errors.New("GET https://cdnuser:pw@cdn.example.com/blobs/1: unexpected status 404 Not Found"),
		},
	} {
		got404 := WrapRegistryError(multi404)
		var f404 *RegistryError
		if !errors.As(got404, &f404) || f404.Method != http.MethodGet || f404.URL != "https://cdnuser:xxxxx@cdn.example.com/blobs/1" || f404.StatusCode != http.StatusNotFound || !errors.Is(got404, ErrNotFound) {
			t.Fatalf("WrapRegistryError(%T foreign 404) = %+v (%v), want GET redacted CDN URL 404", multi404, f404, got404)
		}
		if strings.Contains(got404.Error(), "pw") {
			t.Fatalf("WrapRegistryError(%T foreign 404) leaked password: %q", multi404, got404.Error())
		}
	}

	for _, false404 := range []error{
		errors.Join(
			errors.New("GET https://reg.example.com/v2/blobs/1: stream reset"),
			errors.New("proxy note: unexpected status 404"),
		),
		sliceMultiStoreErr{
			errors.New("GET https://reg.example.com/v2/blobs/1: stream reset"),
			errors.New("proxy note: unexpected status 404"),
		},
		commaMultiUnwrapStoreErr{errs: []error{
			errors.New("GET https://reg.example.com/v2/blobs/1"),
			errors.New("note: unexpected status 404"),
		}},
		commaSliceMultiStoreErr{
			errors.New("GET https://reg.example.com/v2/blobs/1"),
			errors.New("note: unexpected status 404"),
		},
		errors.New("GET https://reg.example.com/v2/blobs/1: proxy note: unexpected status 404"),
		errors.New("GET : unexpected status 404"),
	} {
		gotFalse := WrapRegistryError(false404)
		var fFalse *RegistryError
		if !errors.As(gotFalse, &fFalse) || fFalse.StatusCode != 0 || errors.Is(gotFalse, ErrNotFound) || errors.Is(gotFalse, ErrUnexpectedHTTPStatus) {
			t.Fatalf("WrapRegistryError(%T false 404) = %+v (%v), want StatusCode=0 without ErrNotFound/ErrUnexpectedHTTPStatus", false404, fFalse, gotFalse)
		}
	}

	plainCancelCtx, plainCancel := context.WithCancel(context.Background())
	plainCancel()
	gotWrapped502 := WrapRegistryErrorContext(
		plainCancelCtx,
		fmt.Errorf("GET https://cdn.example.com/blobs/1: unexpected status 502 Bad: %w", context.Canceled),
	)
	var f502 *RegistryError
	if !errors.As(gotWrapped502, &f502) || f502.Method != http.MethodGet || f502.URL != "https://cdn.example.com/blobs/1" || f502.StatusCode != http.StatusBadGateway || f502.Unwrap() != context.Canceled {
		t.Fatalf("WrapRegistryErrorContext(WithCancel, foreign 502 %%w Canceled) = %+v (unwrap=%v)", f502, f502.Unwrap())
	}
}

type sliceMultiStoreErr []error

func (s sliceMultiStoreErr) Error() string {
	parts := make([]string, len(s))
	for i, e := range s {
		parts[i] = e.Error()
	}
	return strings.Join(parts, "\n")
}

type commaSliceMultiStoreErr []error

func (s commaSliceMultiStoreErr) Error() string {
	parts := make([]string, len(s))
	for i, e := range s {
		parts[i] = e.Error()
	}
	return strings.Join(parts, ",")
}

type commaMultiUnwrapStoreErr struct {
	errs []error
}

func (m commaMultiUnwrapStoreErr) Error() string {
	return commaSliceMultiStoreErr(m.errs).Error()
}

func (m commaMultiUnwrapStoreErr) Unwrap() []error {
	return m.errs
}

func TestPropertyContextCausePruningAndPrecedence(t *testing.T) {
	siblingReqURL, err := url.Parse("https://sib:sibpw@other.internal/v2/sib/manifests/v1")
	if err != nil {
		t.Fatal(err)
	}
	causes := []error{
		ErrNotFound,
		oci.ErrAuth,
		fmt.Errorf("wrapped deadline: %w", context.DeadlineExceeded),
		fmt.Errorf("wrapped cancel: %w", context.Canceled),
		&ggcr_transport.Error{
			StatusCode: http.StatusNotFound,
			Request:    &http.Request{Method: http.MethodGet, URL: siblingReqURL},
			Errors:     []ggcr_transport.Diagnostic{{Code: ggcr_transport.BlobUnknownErrorCode}},
		},
		&RegistryError{
			Method:     http.MethodGet,
			URL:        "https://other.internal/v2/sib/blobs/1",
			StatusCode: http.StatusNotFound,
			Codes:      []string{"BLOB_UNKNOWN"},
			Err:        context.DeadlineExceeded,
		},
		errors.New("GET https://sib:sibpw@other.example/blobs/1: unexpected status 404 Not Found"),
		&url.Error{Op: "Post", URL: "https://sib:sibpw@other.internal/webhook", Err: io.EOF},
		nonComparableSliceStoreErr{msg: "error verifying fake", items: []string{"a", "b"}},
	}

	type ctxKind uint8
	const (
		ctxCanceledWithCause ctxKind = iota
		ctxTimeoutWithCause
	)
	type shapeKind uint8
	const (
		shapeBare shapeKind = iota
		shapeURLError
		shapeURLNetOp
		shapeFmtWrap
		shapePingJoin
		shapeDirectRE
		shapeNestedRE
		shapePatchURLInnerRE
	)

	rapid.Check(t, func(rt *rapid.T) {
		cause := rapid.SampledFrom(causes).Draw(rt, "cause")
		ck := rapid.SampledFrom([]ctxKind{ctxCanceledWithCause, ctxTimeoutWithCause}).Draw(rt, "ctxKind")
		sk := rapid.SampledFrom([]shapeKind{
			shapeBare,
			shapeURLError,
			shapeURLNetOp,
			shapeFmtWrap,
			shapePingJoin,
			shapeDirectRE,
			shapeNestedRE,
			shapePatchURLInnerRE,
		}).Draw(rt, "shape")

		var (
			ctx          context.Context
			cancel       func()
			wantSentinel error
			oppSentinel  error
		)
		if ck == ctxCanceledWithCause {
			c, cancelCause := context.WithCancelCause(context.Background())
			cancelCause(cause)
			ctx = c
			cancel = func() {}
			wantSentinel = context.Canceled
			oppSentinel = context.DeadlineExceeded
		} else {
			c, cancelTimeout := context.WithTimeoutCause(context.Background(), -1, cause)
			ctx = c
			cancel = cancelTimeout
			wantSentinel = context.DeadlineExceeded
			oppSentinel = context.Canceled
		}
		defer cancel()

		var inErr error
		switch sk {
		case shapeBare:
			inErr = cause
		case shapeURLError:
			inErr = &url.Error{
				Op:  "Get",
				URL: "https://alice:outer-secret@target.example.com/v2/app/manifests/v1",
				Err: cause,
			}
		case shapeURLNetOp:
			inErr = &url.Error{
				Op:  "Get",
				URL: "https://alice:outer-secret@target.example.com/v2/app/manifests/v1",
				Err: &net.OpError{Op: "read", Net: "tcp", Err: cause},
			}
		case shapeFmtWrap:
			inErr = fmt.Errorf("stream failed: %w", cause)
		case shapePingJoin:
			inErr = errors.Join(
				&url.Error{Op: "Get", URL: "https://127.0.0.1:5000/v2/", Err: io.EOF},
				&url.Error{Op: "Get", URL: "http://127.0.0.1:5000/v2/", Err: cause},
			)
		case shapeDirectRE:
			inErr = &RegistryError{
				Method: http.MethodGet,
				URL:    "https://target.example.com/v2/app/manifests/v1",
				Err:    cause,
			}
		case shapeNestedRE:
			inErr = &RegistryError{
				Method: http.MethodPatch,
				URL:    "https://dst.example.com/v2/app/blobs/uploads/1",
				Err: &RegistryError{
					Method: http.MethodGet,
					URL:    "https://src.example.com/v2/base/blobs/1",
					Err:    cause,
				},
			}
		case shapePatchURLInnerRE:
			inErr = &url.Error{
				Op:  "Patch",
				URL: "https://alice:outer-secret@dst.example.com/v2/app/blobs/uploads/1",
				Err: &RegistryError{
					Method: http.MethodGet,
					URL:    "https://src.example.com/v2/base/blobs/1",
					Err:    cause,
				},
			}
		}

		if gotCtx := ContextErr(ctx, inErr); gotCtx != wantSentinel {
			rt.Fatalf("ContextErr = %v, want %v", gotCtx, wantSentinel)
		}
		if IsRegistryVerificationErrorContext(ctx, inErr) {
			rt.Fatalf("IsRegistryVerificationErrorContext(%T) = true, want false", inErr)
		}
		got := WrapRegistryErrorContext(ctx, inErr)
		if sk == shapeBare {
			if got != wantSentinel {
				rt.Fatalf("WrapRegistryErrorContext(bare) = %T (%v), want bare %v", got, got, wantSentinel)
			}
			return
		}
		var re *RegistryError
		if !errors.As(got, &re) || !errors.Is(got, ErrRegistry) || !errors.Is(got, wantSentinel) {
			rt.Fatalf("WrapRegistryErrorContext = %T (%v), want *RegistryError wrapping %v", got, got, wantSentinel)
		}
		if errors.Is(got, oppSentinel) || errors.Is(got, ErrNotFound) || errors.Is(got, oci.ErrAuth) {
			rt.Fatalf("WrapRegistryErrorContext leaked sentinel: %v", got)
		}
		for _, banned := range []string{"other.internal", "other.example", "sibpw", "outer-secret", "404"} {
			if strings.Contains(got.Error(), banned) {
				rt.Fatalf("WrapRegistryErrorContext leaked %q in %q", banned, got.Error())
			}
		}
	})
}

func TestParseGGCRMethodURLAndClassifyRegistryProtocolLeafMatrix(t *testing.T) {
	var jsonTarget struct {
		Tags []string `json:"tags"`
	}
	syntaxErr := json.Unmarshal([]byte("{bad-json-secret"), &jsonTarget)
	typeErr := json.Unmarshal([]byte(`{"tags":"not-slice-secret"}`), &jsonTarget)
	if syntaxErr == nil || typeErr == nil {
		t.Fatal("expected json syntax and unmarshal type errors")
	}

	const badPortCredURL = "https://alice:matrix-secret-pw@auth.example.com:badport/token"
	_, stdParseErr := url.Parse(badPortCredURL)
	if stdParseErr == nil {
		t.Fatal("expected url.Parse error")
	}
	var stdParseUE *url.Error
	if !errors.As(stdParseErr, &stdParseUE) || stdParseUE.Err == nil {
		t.Fatalf("stdParseErr = %T (%v), want *url.Error", stdParseErr, stdParseErr)
	}
	const wantPortReason = "invalid port after host"

	_, hashPwParseErr := url.Parse("https://alice:matrix-secret-pw#frag@cdn.example.com/blob")
	_, slashPwParseErr := url.Parse("https://alice:matrix-secret-pw/v1@auth.example.com/token")
	_, queryPwParseErr := url.Parse("https://cdnuser:matrix-secret-pw?sig=1@cdn.example.com/blobs/1")
	_, bracketPwParseErr := url.Parse("https://[alice:matrix-secret-pw]/blob")
	_, escapePwParseErr := url.Parse("https://alice:matrix-secret-pw%ZZ@auth.example.com/token")
	_, invalidHostPwParseErr := url.Parse("https://alice:matrix-secret-pw@bad host.example.com/token")
	for _, mustErr := range []error{
		hashPwParseErr,
		slashPwParseErr,
		queryPwParseErr,
		bracketPwParseErr,
		escapePwParseErr,
		invalidHostPwParseErr,
	} {
		if mustErr == nil {
			t.Fatal("expected stdlib url.Parse error")
		}
	}

	if got := safeURLParseReason(nil); got != "" {
		t.Fatalf("safeURLParseReason(nil) = %q, want empty", got)
	}
	if got := safeURLParseReason(&url.Error{Op: "parse", URL: badPortCredURL, Err: nil}); got != "" {
		t.Fatalf("safeURLParseReason(nil Err) = %q, want empty", got)
	}

	for _, rc := range []struct {
		raw  string
		want string
	}{
		{raw: "missing protocol scheme", want: "missing protocol scheme"},
		{raw: " \tmissing protocol scheme\n ", want: "missing protocol scheme"},
		{raw: "net/url: invalid control character in URL", want: "net/url: invalid control character in URL"},
		{raw: "empty url", want: "empty url"},
		{raw: "invalid URI for request", want: "invalid URI for request"},
		{raw: "first path segment in URL cannot contain colon", want: "first path segment in URL cannot contain colon"},
		{raw: "net/url: invalid userinfo", want: "net/url: invalid userinfo"},
		{raw: "invalid IP-literal", want: "invalid IP-literal"},
		{raw: "missing ']' in host", want: "missing ']' in host"},
		{raw: "number of URL query parameters exceeded limit", want: "number of URL query parameters exceeded limit"},
		{raw: "invalid semicolon separator in query", want: "invalid semicolon separator in query"},
		{raw: `invalid port ":s3cr3t" after host`, want: "invalid port after host"},
		{raw: `invalid host: ParseAddr("alice:s3cr3t"): unexpected character`, want: "invalid host"},
		{raw: url.EscapeError("%ZZ").Error(), want: "invalid URL escape"},
		{raw: url.InvalidHostError(" ").Error(), want: "invalid character in host name"},
		{raw: `net/url: invalid character "s3cr3t" in host name`, want: "invalid character in host name"},
		{raw: "", want: ""},
		{raw: "  \t\n ", want: ""},
		{raw: "Authorization Bearer s3cr3t", want: ""},
		{raw: `invalid port ":s3cr3t"`, want: ""},
		{raw: `s3cr3t after host`, want: ""},
		{raw: "invalid host without colon s3cr3t", want: ""},
		{raw: "invalid URL escape", want: ""},
		{raw: `invalid character "s3cr3t" in path`, want: ""},
		{raw: `net/url: invalid character "s3cr3t" in query`, want: ""},
		{raw: "unexpected s3cr3t in host name", want: ""},
	} {
		if got := classifyStdlibURLParseReason(rc.raw); got != rc.want {
			t.Fatalf("classifyStdlibURLParseReason(%q) = %q, want %q", rc.raw, got, rc.want)
		}
	}

	type matrixCase struct {
		name       string
		err        error
		wantMethod string
		wantURL    string
		wantStatus int
		wantUnwrap error
		wantText   string
	}

	cases := []matrixCase{
		// 1. parseGGCRMethodURLError: GET unexpected status across [100, 599] boundaries and invalid forms.
		{
			name:       "method-get-status-100-min-bound",
			err:        errors.New("GET https://alice:matrix-secret-pw@cdn.example.com/blobs/1: unexpected status 100 Continue"),
			wantMethod: http.MethodGet,
			wantURL:    "https://alice:xxxxx@cdn.example.com/blobs/1",
			wantStatus: 100,
			wantText:   "ocifs: registry GET https://alice:xxxxx@cdn.example.com/blobs/1: HTTP 100 Continue",
		},
		{
			name:       "method-get-status-404-not-found",
			err:        errors.New("GET https://alice:matrix-secret-pw@cdn.example.com/blobs/1: unexpected status 404 matrix-secret-pw"),
			wantMethod: http.MethodGet,
			wantURL:    "https://alice:xxxxx@cdn.example.com/blobs/1",
			wantStatus: http.StatusNotFound,
			wantText:   "ocifs: registry GET https://alice:xxxxx@cdn.example.com/blobs/1: HTTP 404 Not Found",
		},
		{
			name:       "method-get-status-599-max-bound",
			err:        errors.New("GET https://alice:matrix-secret-pw@cdn.example.com/blobs/1: unexpected status 599 matrix-secret-pw"),
			wantMethod: http.MethodGet,
			wantURL:    "https://alice:xxxxx@cdn.example.com/blobs/1",
			wantStatus: 599,
			wantText:   "ocifs: registry GET https://alice:xxxxx@cdn.example.com/blobs/1: HTTP 599",
		},
		{
			name:       "method-get-status-099-below-min",
			err:        errors.New("GET https://alice:matrix-secret-pw@cdn.example.com/blobs/1: unexpected status 099 matrix-secret-pw"),
			wantMethod: http.MethodGet,
			wantURL:    "https://alice:xxxxx@cdn.example.com/blobs/1",
			wantUnwrap: ErrUnexpectedHTTPStatus,
			wantText:   "ocifs: registry GET https://alice:xxxxx@cdn.example.com/blobs/1: " + string(ErrUnexpectedHTTPStatus),
		},
		{
			name:       "method-get-status-600-above-max",
			err:        errors.New("GET https://alice:matrix-secret-pw@cdn.example.com/blobs/1: unexpected status 600 matrix-secret-pw"),
			wantMethod: http.MethodGet,
			wantURL:    "https://alice:xxxxx@cdn.example.com/blobs/1",
			wantUnwrap: ErrUnexpectedHTTPStatus,
			wantText:   "ocifs: registry GET https://alice:xxxxx@cdn.example.com/blobs/1: " + string(ErrUnexpectedHTTPStatus),
		},
		{
			name:       "method-get-status-4040-four-digits",
			err:        errors.New("GET https://alice:matrix-secret-pw@cdn.example.com/blobs/1: unexpected status 4040 matrix-secret-pw"),
			wantMethod: http.MethodGet,
			wantURL:    "https://alice:xxxxx@cdn.example.com/blobs/1",
			wantUnwrap: ErrUnexpectedHTTPStatus,
			wantText:   "ocifs: registry GET https://alice:xxxxx@cdn.example.com/blobs/1: " + string(ErrUnexpectedHTTPStatus),
		},
		{
			name:       "method-get-status-non-numeric",
			err:        errors.New("GET https://alice:matrix-secret-pw@cdn.example.com/blobs/1: unexpected status abc matrix-secret-pw"),
			wantMethod: http.MethodGet,
			wantURL:    "https://alice:xxxxx@cdn.example.com/blobs/1",
			wantUnwrap: ErrUnexpectedHTTPStatus,
			wantText:   "ocifs: registry GET https://alice:xxxxx@cdn.example.com/blobs/1: " + string(ErrUnexpectedHTTPStatus),
		},
		{
			name:       "method-get-status-unparseable-url-omitted",
			err:        errors.New("GET https://alice:matrix-secret-pw@cdn.example.com:badport/blobs/1: unexpected status 502 matrix-secret-pw"),
			wantMethod: http.MethodGet,
			wantURL:    "",
			wantStatus: http.StatusBadGateway,
			wantText:   "ocifs: registry GET: HTTP 502 Bad Gateway",
		},

		// 2. parseGGCRMethodURLError: GET Content-Length mismatch and missing Content-Length header.
		{
			name:       "method-get-content-length-mismatch",
			err:        errors.New("GET https://alice:matrix-secret-pw@reg.example.com/v2/app/blobs/1: Content-Length header 5 does not match expected size 9"),
			wantMethod: http.MethodGet,
			wantURL:    "https://alice:xxxxx@reg.example.com/v2/app/blobs/1",
			wantText:   "ocifs: registry GET https://alice:xxxxx@reg.example.com/v2/app/blobs/1: Content-Length header 5 does not match expected size 9",
		},
		{
			name:     "method-get-content-length-bad-got-int",
			err:      errors.New("GET https://alice:matrix-secret-pw@reg.example.com/v2/app/blobs/1: Content-Length header matrix-secret-pw does not match expected size 9"),
			wantText: string(ErrRegistry),
		},
		{
			name:     "method-get-content-length-bad-want-int",
			err:      errors.New("GET https://alice:matrix-secret-pw@reg.example.com/v2/app/blobs/1: Content-Length header 5 does not match expected size 9 matrix-secret-pw"),
			wantText: string(ErrRegistry),
		},
		{
			name:     "method-get-content-length-missing-expected-marker",
			err:      errors.New("GET https://alice:matrix-secret-pw@reg.example.com/v2/app/blobs/1: Content-Length header 5 matrix-secret-pw"),
			wantText: string(ErrRegistry),
		},
		{
			name:     "method-get-content-length-empty-url",
			err:      errors.New("GET : Content-Length header 5 does not match expected size 9"),
			wantText: string(ErrRegistry),
		},
		{
			name:     "method-get-content-length-whitespace-in-url",
			err:      errors.New("GET https://alice:matrix-secret-pw@reg.example.com/v2/ note: Content-Length header 5 does not match expected size 9"),
			wantText: string(ErrRegistry),
		},
		{
			name:       "method-get-missing-content-length-header",
			err:        errors.New("GET https://alice:matrix-secret-pw@reg.example.com/v2/app/manifests/v1: response did not include Content-Length header"),
			wantMethod: http.MethodGet,
			wantURL:    "https://alice:xxxxx@reg.example.com/v2/app/manifests/v1",
			wantText:   "ocifs: registry GET https://alice:xxxxx@reg.example.com/v2/app/manifests/v1: response did not include Content-Length header",
		},

		// 3. parseGGCRMethodURLError: HEAD missing Docker-Content-Digest / Content-Type and multi-error precedence.
		{
			name:       "method-head-missing-docker-content-digest",
			err:        errors.New("HEAD https://alice:matrix-secret-pw@reg.example.com/v2/app/manifests/v1: response did not include Docker-Content-Digest"),
			wantMethod: http.MethodHead,
			wantURL:    "https://alice:xxxxx@reg.example.com/v2/app/manifests/v1",
			wantText:   "ocifs: registry HEAD https://alice:xxxxx@reg.example.com/v2/app/manifests/v1: response did not include Docker-Content-Digest",
		},
		{
			name:       "method-head-missing-docker-content-digest-header",
			err:        errors.New("HEAD https://alice:matrix-secret-pw@reg.example.com/v2/app/manifests/v1: response did not include Docker-Content-Digest header"),
			wantMethod: http.MethodHead,
			wantURL:    "https://alice:xxxxx@reg.example.com/v2/app/manifests/v1",
			wantText:   "ocifs: registry HEAD https://alice:xxxxx@reg.example.com/v2/app/manifests/v1: response did not include Docker-Content-Digest",
		},
		{
			name:       "method-head-missing-content-type-header",
			err:        errors.New("HEAD https://alice:matrix-secret-pw@reg.example.com/v2/app/manifests/v1: response did not include Content-Type header"),
			wantMethod: http.MethodHead,
			wantURL:    "https://alice:xxxxx@reg.example.com/v2/app/manifests/v1",
			wantText:   "ocifs: registry HEAD https://alice:xxxxx@reg.example.com/v2/app/manifests/v1: response did not include Content-Type header",
		},
		{
			name:     "method-head-empty-url",
			err:      errors.New("HEAD : response did not include Docker-Content-Digest"),
			wantText: string(ErrRegistry),
		},
		{
			name:     "method-head-whitespace-in-url",
			err:      errors.New("HEAD https://alice:matrix-secret-pw@reg.example.com/v2/\tnote: response did not include Docker-Content-Digest"),
			wantText: string(ErrRegistry),
		},
		{
			name:     "method-head-unrecognized-suffix",
			err:      errors.New("HEAD https://alice:matrix-secret-pw@reg.example.com/v2/app/manifests/v1: matrix-secret-pw"),
			wantText: string(ErrRegistry),
		},
		{
			name: "method-multierr-first-match-wins",
			err: errors.Join(
				errors.New("HEAD https://alice:matrix-secret-pw@reg.example.com/v2/first/manifests/v1: response did not include Docker-Content-Digest"),
				errors.New("HEAD https://alice:matrix-secret-pw@reg.example.com/v2/second/manifests/v1: response did not include Docker-Content-Digest"),
			),
			wantMethod: http.MethodHead,
			wantURL:    "https://alice:xxxxx@reg.example.com/v2/first/manifests/v1",
			wantText:   "ocifs: registry HEAD https://alice:xxxxx@reg.example.com/v2/first/manifests/v1: response did not include Docker-Content-Digest",
		},
		{
			name: "method-content-length-canceled-clears-detail",
			err: errors.Join(
				errors.New("GET https://alice:matrix-secret-pw@reg.example.com/v2/app/blobs/1: Content-Length header 5 does not match expected size 9"),
				context.Canceled,
			),
			wantMethod: http.MethodGet,
			wantURL:    "https://alice:xxxxx@reg.example.com/v2/app/blobs/1",
			wantUnwrap: context.Canceled,
			wantText:   "ocifs: registry GET https://alice:xxxxx@reg.example.com/v2/app/blobs/1: context canceled",
		},

		// 4. classifyRegistryProtocolLeaf: JSON syntax/type errors.
		{
			name:     "protocol-json-syntax-wrapped",
			err:      fmt.Errorf("decoding payload matrix-secret-pw: %w", syntaxErr),
			wantText: "ocifs: registry: " + syntaxErr.Error(),
		},
		{
			name:     "protocol-json-unmarshal-type-wrapped",
			err:      fmt.Errorf("decoding payload matrix-secret-pw: %w", typeErr),
			wantText: "ocifs: registry: " + typeErr.Error(),
		},

		// 5. classifyRegistryProtocolLeaf: token-server redirect refusals.
		{
			name:     "protocol-token-redirect-valid-https",
			err:      errors.New(`refusing token-server redirect to "https://alice:matrix-secret-pw@127.0.0.1/token": matrix-secret-pw`),
			wantText: `ocifs: registry: refusing token-server redirect to "https://alice:xxxxx@127.0.0.1/token"`,
		},
		{
			name:     "protocol-token-redirect-non-http-scheme",
			err:      errors.New(`refusing token-server redirect to "ftp://alice:matrix-secret-pw@evil.io/token": disallowed`),
			wantText: `ocifs: registry: refusing token-server redirect to "<redacted>"`,
		},
		{
			name:     "protocol-token-redirect-wrapping-url-parse-error",
			err:      fmt.Errorf("refusing token-server redirect to %q: %w", badPortCredURL, stdParseErr),
			wantText: `ocifs: registry: refusing token-server redirect to "<redacted>"`,
		},
		{
			name:     "protocol-token-redirect-malformed-quote",
			err:      errors.New(`refusing token-server redirect to "https://alice:matrix-secret-pw@127.0.0.1/unterminated`),
			wantText: `ocifs: registry: refusing token-server redirect to "<redacted>"`,
		},

		// 6. classifyRegistryProtocolLeaf: URL parse prefixes and safeURLParseReason matrix.
		{
			name:     "protocol-invalid-realm-with-parse-error",
			err:      fmt.Errorf("invalid realm in www-authenticate: %w", fmt.Errorf("parsing realm %q: %w", badPortCredURL, stdParseErr)),
			wantText: `ocifs: registry: invalid realm in www-authenticate: parsing realm "<redacted>": ` + wantPortReason,
		},
		{
			name:     "protocol-invalid-realm-without-url-error-node",
			err:      errors.New(`invalid realm in www-authenticate: parsing realm "https://alice:matrix-secret-pw@auth.example.com:badport"`),
			wantText: `ocifs: registry: invalid realm in www-authenticate: parsing realm "<redacted>"`,
		},
		{
			name:     "protocol-foreign-layer-url-with-parse-error",
			err:      fmt.Errorf("parsing foreign layer URL %q: %w", badPortCredURL, stdParseErr),
			wantText: `ocifs: registry: parsing foreign layer URL "<redacted>": ` + wantPortReason,
		},
		{
			name:     "protocol-foreign-layer-url-without-url-error-node",
			err:      errors.New(`parsing foreign layer URL "https://alice:matrix-secret-pw@cdn.example.com:badport"`),
			wantText: `ocifs: registry: parsing foreign layer URL "<redacted>"`,
		},
		{
			name:     "protocol-location-header-with-parse-error",
			err:      fmt.Errorf("failed to parse Location header %q: %w", badPortCredURL, stdParseErr),
			wantText: `ocifs: registry: failed to parse Location header "<redacted>": ` + wantPortReason,
		},
		{
			name:     "protocol-location-header-stdlib-percent-v-format",
			err:      fmt.Errorf("failed to parse Location header %q: %v", badPortCredURL+"#frag", stdParseErr),
			wantText: `ocifs: registry: failed to parse Location header "<redacted>": ` + wantPortReason,
		},
		{
			name:     "protocol-location-header-without-url-error-node",
			err:      errors.New(`failed to parse Location header "https://alice:matrix-secret-pw@cdn.example.com:badport"`),
			wantText: `ocifs: registry: failed to parse Location header "<redacted>"`,
		},
		{
			name:     "protocol-location-header-unterminated-first-quote",
			err:      errors.New(`failed to parse Location header "https://alice:matrix-secret-pw@cdn.example.com:badport`),
			wantText: `ocifs: registry: failed to parse Location header "<redacted>"`,
		},
		{
			name:     "protocol-location-header-unterminated-second-quote",
			err:      errors.New(`failed to parse Location header "https://alice:matrix-secret-pw@h:bad": parse "https://alice:matrix-secret-pw@h:bad`),
			wantText: `ocifs: registry: failed to parse Location header "<redacted>"`,
		},
		{
			name:     "protocol-location-header-missing-reason-colon",
			err:      errors.New(`failed to parse Location header "https://alice:matrix-secret-pw@h:bad": parse "https://alice:matrix-secret-pw@h:bad"`),
			wantText: `ocifs: registry: failed to parse Location header "<redacted>"`,
		},
		{
			name:     "protocol-location-header-unsafe-inline-reason-excluded",
			err:      errors.New(`failed to parse Location header "matrix-secret-pw": parse "rel": bad matrix-secret-pw`),
			wantText: `ocifs: registry: failed to parse Location header "<redacted>"`,
		},
		{
			name:     "protocol-bare-url-parse-safe-reason",
			err:      stdParseErr,
			wantText: "ocifs: registry: invalid registry URL: " + wantPortReason,
		},
		{
			name:     "protocol-bare-url-parse-password-hash-fragment",
			err:      hashPwParseErr,
			wantText: "ocifs: registry: invalid registry URL: invalid port after host",
		},
		{
			name:     "protocol-bare-url-parse-password-slash",
			err:      slashPwParseErr,
			wantText: "ocifs: registry: invalid registry URL: invalid port after host",
		},
		{
			name:     "protocol-bare-url-parse-password-query",
			err:      queryPwParseErr,
			wantText: "ocifs: registry: invalid registry URL: invalid port after host",
		},
		{
			name:     "protocol-bare-url-parse-bracketed-authority",
			err:      bracketPwParseErr,
			wantText: "ocifs: registry: invalid registry URL: invalid host",
		},
		{
			name:     "protocol-location-percent-v-password-hash-fragment",
			err:      fmt.Errorf("failed to parse Location header %q: %v", "https://alice:matrix-secret-pw#frag@cdn.example.com/blob", hashPwParseErr),
			wantText: `ocifs: registry: failed to parse Location header "<redacted>": invalid port after host`,
		},
		{
			name:     "protocol-location-percent-v-bracketed-authority",
			err:      fmt.Errorf("failed to parse Location header %q: %v", "https://[alice:matrix-secret-pw]/blob", bracketPwParseErr),
			wantText: `ocifs: registry: failed to parse Location header "<redacted>": invalid host`,
		},
		{
			name:     "protocol-bare-url-parse-escape-error-real",
			err:      escapePwParseErr,
			wantText: "ocifs: registry: invalid registry URL: invalid URL escape",
		},
		{
			name:     "protocol-bare-url-parse-escape-error-typed",
			err:      &url.Error{Op: "parse", URL: badPortCredURL, Err: url.EscapeError("%ZZmatrix-secret-pw")},
			wantText: "ocifs: registry: invalid registry URL: invalid URL escape",
		},
		{
			name:     "protocol-bare-url-parse-invalid-host-error-real",
			err:      invalidHostPwParseErr,
			wantText: "ocifs: registry: invalid registry URL: invalid character in host name",
		},
		{
			name:     "protocol-bare-url-parse-invalid-host-error-typed",
			err:      &url.Error{Op: "parse", URL: badPortCredURL, Err: url.InvalidHostError("matrix-secret-pw")},
			wantText: "ocifs: registry: invalid registry URL: invalid character in host name",
		},
		{
			name:     "protocol-bare-url-parse-invalid-host-net-url-prefix",
			err:      &url.Error{Op: "parse", URL: badPortCredURL, Err: errors.New(`net/url: invalid character "matrix-secret-pw" in host name`)},
			wantText: "ocifs: registry: invalid registry URL: invalid character in host name",
		},
		{
			name:     "protocol-bare-url-parse-exact-invalid-userinfo",
			err:      &url.Error{Op: "parse", URL: badPortCredURL, Err: errors.New("net/url: invalid userinfo")},
			wantText: "ocifs: registry: invalid registry URL: net/url: invalid userinfo",
		},
		{
			name:     "protocol-bare-url-parse-exact-missing-scheme",
			err:      &url.Error{Op: "parse", URL: badPortCredURL, Err: errors.New("missing protocol scheme")},
			wantText: "ocifs: registry: invalid registry URL: missing protocol scheme",
		},
		{
			name:     "protocol-bare-url-parse-unrecognized-authorization-bearer",
			err:      &url.Error{Op: "parse", URL: "rel", Err: errors.New("Authorization Bearer matrix-secret-pw")},
			wantText: "ocifs: registry: invalid registry URL",
		},
		{
			name:     "protocol-bare-url-parse-nil-inner-err",
			err:      &url.Error{Op: "parse", URL: badPortCredURL, Err: nil},
			wantText: "ocifs: registry: invalid registry URL",
		},
		{
			name:     "protocol-bare-url-parse-whitespace-inner-err",
			err:      &url.Error{Op: "parse", URL: badPortCredURL, Err: errors.New("  \t\n ")},
			wantText: "ocifs: registry: invalid registry URL",
		},
		{
			name:     "protocol-bare-url-parse-scheme-in-reason-excluded",
			err:      &url.Error{Op: "parse", URL: "rel", Err: errors.New("target https://matrix-secret-pw.internal/x")},
			wantText: "ocifs: registry: invalid registry URL",
		},
		{
			name:     "protocol-bare-url-parse-at-in-reason-excluded",
			err:      &url.Error{Op: "parse", URL: "rel", Err: errors.New("userinfo alice:matrix-secret-pw@host")},
			wantText: "ocifs: registry: invalid registry URL",
		},
		{
			name:     "protocol-bare-url-parse-echoed-url-in-reason-excluded",
			err:      &url.Error{Op: "parse", URL: "matrix-secret-pw", Err: errors.New("bad token matrix-secret-pw")},
			wantText: "ocifs: registry: invalid registry URL",
		},
		{
			name: "protocol-joined-url-parse-first-wins",
			err: errors.Join(
				&url.Error{Op: "parse", URL: badPortCredURL, Err: errors.New("missing protocol scheme")},
				&url.Error{Op: "parse", URL: badPortCredURL, Err: errors.New("empty url")},
			),
			wantText: "ocifs: registry: invalid registry URL: missing protocol scheme",
		},

		// 7. classifyRegistryProtocolLeaf: auth/pagination header format & payload verification errors.
		{
			name:     "protocol-no-token-in-bearer-response",
			err:      errors.New("no token in bearer response:\n{\"secret\":\"matrix-secret-pw\"}"),
			wantText: "ocifs: registry: no token in bearer response",
		},
		{
			name:     "protocol-malformed-www-authenticate",
			err:      errors.New("malformed www-authenticate, missing realm: map[token:matrix-secret-pw]"),
			wantText: "ocifs: registry: malformed www-authenticate, missing realm",
		},
		{
			name:     "protocol-failed-to-parse-link-header",
			err:      errors.New("failed to parse link header: missing '<' in: https://u:matrix-secret-pw@reg.io/v2/"),
			wantText: "ocifs: registry: failed to parse link header",
		},
		{
			name: "protocol-joined-leaves-first-wins",
			err: errors.Join(
				errors.New("no token in bearer response: matrix-secret-pw"),
				errors.New("malformed www-authenticate, missing realm: matrix-secret-pw"),
			),
			wantText: "ocifs: registry: no token in bearer response",
		},
		{
			name:     "protocol-manifest-limit",
			err:      errors.New(ggcrDefaultManifestLimitError),
			wantText: "ocifs: registry: " + ggcrDefaultManifestLimitError,
		},
		{
			name:     "protocol-non-manifest-64k-limit-omitted",
			err:      errors.New("body exceeds 65536 byte limit"),
			wantText: string(ErrRegistry),
		},
		{
			name:     "protocol-manifest-digest-mismatch",
			err:      errors.New(`manifest digest: "sha256:aa" does not match requested digest: "sha256:bb" for "reg.io/matrix-secret-pw"`),
			wantText: "ocifs: registry: manifest digest mismatch",
		},
		{
			name:     "protocol-manifest-digest-partial-prefix-omitted",
			err:      errors.New(`manifest digest: "sha256:aa" matrix-secret-pw`),
			wantText: string(ErrRegistry),
		},
		{
			name:     "protocol-error-verifying",
			err:      errors.New("error verifying sha256:aa: matrix-secret-pw"),
			wantText: "ocifs: registry: payload verification failed",
		},

		// 8. Unrecognized arbitrary untyped errors omitted at construction.
		{
			name:     "unrecognized-arbitrary-proxy-prose-omitted",
			err:      errors.New("upstream gateway failure: Authorization Bearer matrix-secret-pw"),
			wantText: string(ErrRegistry),
		},
		{
			name:     "unrecognized-scheme-relative-userinfo-omitted",
			err:      errors.New("//alice:matrix-secret-pw@vault.local/v1"),
			wantText: string(ErrRegistry),
		},
	}

	for _, tc := range cases {
		got := WrapRegistryError(tc.err)
		var re *RegistryError
		if !errors.As(got, &re) || !errors.Is(got, ErrRegistry) {
			t.Fatalf("%s: WrapRegistryError = %T (%v), want *RegistryError", tc.name, got, got)
		}
		if re.Method != tc.wantMethod || re.URL != tc.wantURL || re.StatusCode != tc.wantStatus {
			t.Fatalf(
				"%s: coordinates = (Method=%q, URL=%q, StatusCode=%d), want (%q, %q, %d)",
				tc.name, re.Method, re.URL, re.StatusCode, tc.wantMethod, tc.wantURL, tc.wantStatus,
			)
		}
		if re.Unwrap() != tc.wantUnwrap {
			t.Fatalf("%s: Unwrap() = %T (%v), want %T (%v)", tc.name, re.Unwrap(), re.Unwrap(), tc.wantUnwrap, tc.wantUnwrap)
		}
		if re.Unwrap() != nil && re.detail != "" {
			t.Fatalf("%s: non-nil Unwrap() retained stale detail %q", tc.name, re.detail)
		}
		if got.Error() != tc.wantText {
			t.Fatalf("%s: Error() = %q, want %q", tc.name, got.Error(), tc.wantText)
		}
		for _, banned := range []string{"matrix-secret-pw", "badport", "%ZZ"} {
			if strings.Contains(got.Error(), banned) {
				t.Fatalf("%s: leaked %q in %q", tc.name, banned, got.Error())
			}
		}
	}
}
