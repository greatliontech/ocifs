package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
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
	if !strings.Contains(wLoc.Error(), `":badport"`) {
		t.Fatalf("wLoc = %q, want non-URL diagnostic token \":badport\" preserved", wLoc.Error())
	}
	for cur := wLoc; cur != nil; cur = errors.Unwrap(cur) {
		if strings.Contains(cur.Error(), locSecret) {
			t.Fatalf("wLoc leaked %q in chain node %q", locSecret, cur.Error())
		}
	}

	// Paired negative control: a typed sentinel error containing non-URL quoted tokens
	// like "10s" and ":443" is not flattened by URL redaction.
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
			wantSentinel:   errUnexpectedHTTPStatus,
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
			wantSentinel:   errUnexpectedHTTPStatus,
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

	// 3. Truncated bearer-token / www-authenticate errors preceded by a credentialed URL
	//    must BOTH truncate the trailing payload AND redact the preceding URL credentials.
	for _, tc := range []struct {
		name       string
		err        error
		preSecret  string
		postSecret string
		wantURL    string
	}{
		{
			name:       "wrapped-url-before-bearer-truncation",
			err:        errors.New("token exchange at https://alice:pre-bearer-secret@auth.example.com/token: no token in bearer response:\n{\"raw\":\"post-bearer-secret\"}"),
			preSecret:  "pre-bearer-secret",
			postSecret: "post-bearer-secret",
			wantURL:    "https://alice:xxxxx@auth.example.com/token:",
		},
		{
			name: "joined-url-error-and-bearer-truncation",
			err: errors.Join(
				errors.New("HEAD https://bob:pre-join-secret@reg.example.com/v2/team/app/manifests/v1: response did not include Docker-Content-Digest"),
				errors.New("no token in bearer response:\n{\"raw\":\"post-join-secret\"}"),
			),
			preSecret:  "pre-join-secret",
			postSecret: "post-join-secret",
			wantURL:    "https://bob:xxxxx@reg.example.com/v2/team/app/manifests/v1:",
		},
	} {
		w := WrapRegistryError(tc.err)
		var re *RegistryError
		if !errors.As(w, &re) || !errors.Is(w, ErrRegistry) {
			t.Fatalf("%s: WrapRegistryError = %v, want *RegistryError", tc.name, w)
		}
		if !strings.Contains(w.Error(), tc.wantURL) {
			t.Fatalf("%s: wrapped error %q missing redacted URL %q", tc.name, w.Error(), tc.wantURL)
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
		secret := "SECRET_" + rapid.StringMatching(`[A-Za-z0-9]{12,24}`).Draw(rt, "secret")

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
				status := rapid.SampledFrom([]string{"", "500\t" + secret, "999 " + secret, "abc " + secret}).Draw(rt, "weirdStatus")
				return fmt.Errorf("GET https://%s:%s@%s/blobs/sha256:aa: unexpected status %s", user, secret, host, status)
			}),
			rapid.Custom(func(rt *rapid.T) error {
				user := rapid.StringMatching(`[a-z]{3,10}`).Draw(rt, "user")
				host := rapid.StringMatching(`[a-z]{3,8}\.example\.com`).Draw(rt, "host")
				truncPfx := rapid.SampledFrom(ggcrTruncatePrefixes[:]).Draw(rt, "truncPfx")
				return fmt.Errorf("HEAD https://%s:%s@%s/v2/app/manifests/v1: %s %s", user, secret, host, truncPfx, secret)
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
			if strings.Contains(cur.Error(), secret) {
				rt.Fatalf("error chain leaked secret %q in %q", secret, cur.Error())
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
