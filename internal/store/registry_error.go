package store

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"reflect"
	"slices"
	"strconv"
	"strings"

	ggcr_transport "github.com/google/go-containerregistry/pkg/v1/remote/transport"

	"github.com/greatliontech/ocifs/internal/oci"
)

// ErrRegistry classifies remote OCI registry HTTP, authentication,
// pagination, and network transport failures.
const ErrRegistry Error = "ocifs: registry transport failure"

// ErrNotFound classifies remote OCI registry lookup failures where the
// requested manifest, repository, tag, or blob does not exist (HTTP 404
// or OCI diagnostic codes MANIFEST_UNKNOWN, NAME_UNKNOWN, or
// BLOB_UNKNOWN).
const ErrNotFound Error = "ocifs: registry artifact not found"

// RegistryError reports a sanitized remote OCI registry HTTP or
// transport failure without retaining raw upstream HTTP response bodies,
// request headers, or URL userinfo passwords.
type RegistryError struct {
	Method     string
	URL        string
	StatusCode int
	Codes      []string
	Err        error
	detail     string
}

// Error formats the registry failure deterministically from its typed
// fields using standard HTTP status text rather than upstream server
// reason phrases or response bodies.
func (e *RegistryError) Error() string {
	if e == nil {
		return string(ErrRegistry)
	}
	var b strings.Builder
	b.WriteString("ocifs: registry")
	if e.Method != "" {
		b.WriteByte(' ')
		b.WriteString(e.Method)
	}
	if e.URL != "" {
		b.WriteByte(' ')
		b.WriteString(e.URL)
	}
	if e.StatusCode > 0 {
		b.WriteString(": HTTP ")
		b.WriteString(strconv.Itoa(e.StatusCode))
		if text := http.StatusText(e.StatusCode); text != "" {
			b.WriteByte(' ')
			b.WriteString(text)
		}
	}
	if len(e.Codes) > 0 {
		b.WriteString(" (")
		b.WriteString(strings.Join(e.Codes, ", "))
		b.WriteByte(')')
	}
	if e.Err != nil {
		b.WriteString(": ")
		b.WriteString(e.Err.Error())
	} else if e.detail != "" {
		b.WriteString(": ")
		b.WriteString(e.detail)
	}
	if e.Method == "" && e.URL == "" && e.StatusCode <= 0 && len(e.Codes) == 0 && e.Err == nil && e.detail == "" {
		return string(ErrRegistry)
	}
	return b.String()
}

// Unwrap returns the single underlying causal error, if any.
func (e *RegistryError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

// Is matches ErrRegistry on all non-nil RegistryError values and
// additionally matches ErrNotFound on HTTP 404 or standard OCI
// distribution not-found diagnostic codes.
func (e *RegistryError) Is(target error) bool {
	if e == nil {
		return false
	}
	if target == ErrRegistry {
		return true
	}
	if target == ErrNotFound {
		if e.StatusCode == http.StatusNotFound {
			return true
		}
		for _, c := range e.Codes {
			switch c {
			case "MANIFEST_UNKNOWN", "NAME_UNKNOWN", "BLOB_UNKNOWN":
				return true
			}
		}
	}
	return false
}

// ggcrDefaultManifestLimitError is the exact HTTP-200 manifest body size
// error emitted by go-containerregistry (defaultManifestLimit = 100 MiB),
// distinct from its 64 KiB non-2xx HTTP error and bearer-token body limit.
const ggcrDefaultManifestLimitError = "body exceeds 104857600 byte limit"

// ErrUnexpectedHTTPStatus reports a foreign-layer HTTP response whose
// status line did not carry a standard 3-digit HTTP status code in [100, 599].
const ErrUnexpectedHTTPStatus Error = "ocifs: unexpected HTTP response status"

// WrapRegistryError converts remote OCI registry and HTTP transport
// failures into *RegistryError, stripping raw HTTP bodies, request
// headers, and URL userinfo passwords while preserving bare context
// errors and underlying network/context causes.
func WrapRegistryError(err error) error {
	return WrapRegistryErrorContext(nil, err)
}

// WrapRegistryErrorContext converts remote OCI registry and HTTP
// transport failures into *RegistryError like WrapRegistryError while
// mapping context.Cause(ctx) to ctx.Err() when ctx has been canceled or
// exceeded its deadline with a custom cause.
func WrapRegistryErrorContext(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	stopCtxErr, stopCause := activeContextCause(ctx)
	if stopCause != nil && sameErrorNode(err, stopCause) {
		return stopCtxErr
	}
	if err == context.Canceled || err == context.DeadlineExceeded {
		return err
	}
	ctxCause := ContextErr(ctx, err)
	if ctxCause == nil {
		if authErr, ok := ExtractAuthError(err); ok {
			return authErr
		}
	}

	var te *ggcr_transport.Error
	walkErrorTreePruned(err, stopCause, stopCtxErr, func(cur error) {
		if te != nil {
			return
		}
		if t, ok := cur.(*ggcr_transport.Error); ok {
			te = t
		}
	})
	if te != nil {
		var method, redactedURL string
		if te.Request != nil {
			method = strings.ToUpper(strings.TrimSpace(te.Request.Method))
			redactedURL = redactHTTPURL(te.Request.URL)
		}
		var codes []string
		for _, d := range te.Errors {
			code := string(d.Code)
			if validOCIDiagnosticCode(code) {
				codes = append(codes, code)
			}
		}
		return &RegistryError{
			Method:     method,
			URL:        redactedURL,
			StatusCode: te.StatusCode,
			Codes:      codes,
			Err:        ctxCause,
		}
	}

	if methodRE, ok := parseGGCRMethodURLError(err, stopCause, stopCtxErr); ok {
		if ctxCause != nil {
			methodRE.Err = ctxCause
			methodRE.detail = ""
		}
		return methodRE
	}

	if uErr, ok := selectURLError(err, ctxCause, stopCause, stopCtxErr); ok {
		method := strings.ToUpper(strings.TrimSpace(uErr.Op))
		redactedURL := redactRawHTTPURL(uErr.URL)
		cause, detail := sanitizeOrPreserveRegistryCause(
			unwrapURLErrorCausePruned(uErr.Err, stopCause, stopCtxErr),
			ctxCause,
			stopCause,
			stopCtxErr,
		)
		return &RegistryError{
			Method: method,
			URL:    redactedURL,
			Err:    cause,
			detail: detail,
		}
	}

	if existing := firstRegistryErrorPruned(err, stopCause, stopCtxErr); existing != nil {
		return pruneRegistryError(existing, ctxCause, stopCause, stopCtxErr)
	}

	cause, detail := sanitizeOrPreserveRegistryCause(err, ctxCause, stopCause, stopCtxErr)
	return &RegistryError{
		Err:    cause,
		detail: detail,
	}
}

func nodeMatchesTarget(cur, target error) bool {
	if sameErrorNode(cur, target) {
		return true
	}
	matcher, ok := cur.(interface{ Is(error) bool })
	return ok && matcher.Is(target)
}

func errorTreeIsPruned(err, stopCause, stopCtxErr, target error) bool {
	found := false
	walkErrorTreePruned(err, stopCause, stopCtxErr, func(cur error) {
		if !found && nodeMatchesTarget(cur, target) {
			found = true
		}
	})
	return found
}

// ExtractAuthError returns the outermost non-wrapper causal node in err
// matching oci.ErrAuth, preserving caller Keychain domain errors
// (whether matching via Is or Unwrap) intact for errors.As.
func ExtractAuthError(err error) (error, bool) {
	var found error
	walkErrorTree(err, func(cur error) {
		if found != nil || !errors.Is(cur, oci.ErrAuth) || isAuthWrapperNode(cur) {
			return
		}
		found = cur
	})
	return found, found != nil
}

func isAuthWrapperNode(cur error) bool {
	if nodeMatchesTarget(cur, oci.ErrAuth) {
		return false
	}
	if _, ok := asNodeURLError(cur); ok {
		return true
	}
	if _, ok := cur.(interface{ Unwrap() []error }); ok {
		return true
	}
	switch cur.(type) {
	case *RegistryError, *ArtifactError, *StoreError:
		return true
	}
	t := reflect.TypeOf(cur)
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	pkg := t.PkgPath()
	return t.Kind() == reflect.Slice ||
		pkg == "fmt" ||
		pkg == "errors" ||
		pkg == "net/url" ||
		strings.HasPrefix(pkg, "github.com/google/go-containerregistry") ||
		(pkg == "github.com/greatliontech/ocifs" && t.Name() == "BuildError")
}

func firstRegistryErrorPruned(err, stopCause, stopCtxErr error) *RegistryError {
	var found *RegistryError
	walkErrorTreePruned(err, stopCause, stopCtxErr, func(cur error) {
		if found != nil {
			return
		}
		if re, ok := cur.(*RegistryError); ok {
			found = re
		}
	})
	return found
}

func hasForeignStopCause(err, stopCause, stopCtxErr error) bool {
	return stopCause != nil && !sameErrorNode(stopCause, stopCtxErr) && errorTreeContains(err, stopCause)
}

func isPreservedRegistryCause(cause error) bool {
	if cause == nil {
		return false
	}
	var nestedUE *url.Error
	if errors.As(cause, &nestedUE) {
		return false
	}
	if _, ok := cause.(*RegistryError); ok {
		return true
	}
	if cause == context.Canceled || cause == context.DeadlineExceeded {
		return true
	}
	if _, ok := cause.(oci.Error); ok {
		return true
	}
	if isOSCause(cause) {
		return true
	}
	if _, ok := cause.(net.Error); ok {
		return true
	}
	switch cause.(type) {
	case *tls.CertificateVerificationError,
		x509.CertificateInvalidError, *x509.CertificateInvalidError,
		x509.UnknownAuthorityError, *x509.UnknownAuthorityError,
		x509.HostnameError, *x509.HostnameError,
		x509.SystemRootsError, *x509.SystemRootsError:
		return true
	}
	switch cause {
	case io.EOF,
		io.ErrUnexpectedEOF,
		io.ErrClosedPipe,
		net.ErrClosed,
		http.ErrSchemeMismatch,
		http.ErrServerClosed:
		return true
	}
	return false
}

func pruneRegistryError(existing *RegistryError, ctxCause, stopCause, stopCtxErr error) *RegistryError {
	if !hasForeignStopCause(existing, stopCause, stopCtxErr) &&
		(ctxCause == nil || errorTreeIsPruned(existing, stopCause, stopCtxErr, ctxCause)) {
		return existing
	}
	cp := *existing
	cp.Codes = slices.Clone(existing.Codes)
	if innerRE, ok := existing.Err.(*RegistryError); ok && !(stopCause != nil && sameErrorNode(innerRE, stopCause)) {
		cp.Err = pruneRegistryError(innerRE, ctxCause, stopCause, stopCtxErr)
		if ctxCause != nil {
			cp.detail = ""
		}
	} else {
		cause, detail := sanitizeOrPreserveRegistryCause(existing.Err, ctxCause, stopCause, stopCtxErr)
		cp.Err = cause
		if ctxCause != nil || detail != "" {
			cp.detail = detail
		}
	}
	return &cp
}

func sanitizeOrPreserveRegistryCause(cause, ctxCause, stopCause, stopCtxErr error) (error, string) {
	if cause != nil && !(stopCause != nil && sameErrorNode(cause, stopCause)) {
		if innerRE := firstRegistryErrorPruned(cause, stopCause, stopCtxErr); innerRE != nil {
			if prunedRE := pruneRegistryError(innerRE, ctxCause, stopCause, stopCtxErr); isPreservedRegistryCause(prunedRE) {
				return prunedRE, ""
			}
		}
	}
	if ctxCause != nil && hasForeignStopCause(cause, stopCause, stopCtxErr) {
		return ctxCause, ""
	}
	var detail string
	if cause != nil && !isPreservedRegistryCause(cause) {
		detail = classifyRegistryProtocolLeaf(cause, stopCause, stopCtxErr)
		cause = nil
	}
	if ctxCause != nil && (cause == nil || !errorTreeIsPruned(cause, stopCause, stopCtxErr, ctxCause)) {
		cause = ctxCause
		detail = ""
	}
	return cause, detail
}

// IsRegistryVerificationError reports whether err is a third-party
// registry payload verification failure (mismatched digest, size,
// Content-Length, or manifest body byte limit on an HTTP 200 response)
// rather than an HTTP status, network transport, or context error.
func IsRegistryVerificationError(err error) bool {
	return IsRegistryVerificationErrorContext(nil, err)
}

// IsRegistryVerificationErrorContext reports whether err is a
// third-party registry payload verification failure like
// IsRegistryVerificationError while excluding errors carrying
// context.Cause(ctx) when ctx is done.
func IsRegistryVerificationErrorContext(ctx context.Context, err error) bool {
	if err == nil || ContextErr(ctx, err) != nil {
		return false
	}
	if _, ok := ExtractAuthError(err); ok {
		return false
	}
	var te *ggcr_transport.Error
	if errors.As(err, &te) {
		return false
	}
	var ue *url.Error
	if errors.As(err, &ue) {
		return false
	}
	found := false
	walkErrorTree(err, func(cur error) {
		if found {
			return
		}
		msg := cur.Error()
		switch {
		case strings.HasPrefix(msg, "error verifying "):
			found = true
		case strings.HasPrefix(msg, "manifest digest: ") && strings.Contains(msg, " does not match requested digest: "):
			found = true
		case strings.Contains(msg, ": Content-Length header ") && strings.Contains(msg, " does not match expected size "):
			found = true
		case msg == ggcrDefaultManifestLimitError:
			found = true
		}
	})
	return found
}

func sameErrorNode(a, b error) bool {
	if a == nil || b == nil {
		return a == b
	}
	va := reflect.ValueOf(a)
	vb := reflect.ValueOf(b)
	if va.Type() != vb.Type() {
		return false
	}
	if va.Comparable() {
		return a == b
	}
	return reflect.DeepEqual(a, b)
}

func errorTreeContains(err, target error) bool {
	if err == nil || target == nil {
		return false
	}
	found := false
	walkErrorTree(err, func(cur error) {
		if !found && sameErrorNode(cur, target) {
			found = true
		}
	})
	return found
}

func activeContextCause(ctx context.Context) (ctxErr error, cause error) {
	if ctx == nil {
		return nil, nil
	}
	ctxErr = ctx.Err()
	if ctxErr == nil {
		return nil, nil
	}
	return ctxErr, context.Cause(ctx)
}

func matchesContextCause(ctx context.Context, err error) bool {
	_, cause := activeContextCause(ctx)
	return errorTreeContains(err, cause)
}

// ContextErr returns ctx.Err() when ctx is done and err carries
// context.Cause(ctx), or otherwise returns context.DeadlineExceeded or
// context.Canceled when err carries either sentinel.
func ContextErr(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if matchesContextCause(ctx, err) {
		return ctx.Err()
	}
	return contextCause(err)
}

func contextCause(err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return context.DeadlineExceeded
	}
	if errors.Is(err, context.Canceled) {
		return context.Canceled
	}
	return nil
}

func walkErrorTree(err error, fn func(error)) {
	walkErrorTreePruned(err, nil, nil, fn)
}

func walkErrorTreePruned(err, stopCause, stopReplacement error, fn func(error)) {
	if err == nil {
		return
	}
	if stopCause != nil && sameErrorNode(err, stopCause) {
		if stopReplacement != nil {
			fn(stopReplacement)
		}
		return
	}
	fn(err)
	if multi, ok := err.(interface{ Unwrap() []error }); ok {
		for _, child := range multi.Unwrap() {
			walkErrorTreePruned(child, stopCause, stopReplacement, fn)
		}
		return
	}
	if single, ok := err.(interface{ Unwrap() error }); ok {
		walkErrorTreePruned(single.Unwrap(), stopCause, stopReplacement, fn)
		return
	}
	if rv := reflect.ValueOf(err); rv.IsValid() && rv.Kind() == reflect.Slice {
		for i := 0; i < rv.Len(); i++ {
			elem := rv.Index(i)
			if elem.CanInterface() {
				if child, ok := elem.Interface().(error); ok {
					walkErrorTreePruned(child, stopCause, stopReplacement, fn)
				}
			}
		}
	}
}

func asNodeURLError(cur error) (*url.Error, bool) {
	if u, ok := cur.(*url.Error); ok {
		return u, u != nil
	}
	if aser, ok := cur.(interface{ As(any) bool }); ok {
		var u *url.Error
		if aser.As(&u) {
			return u, u != nil
		}
	}
	return nil, false
}

func isURLParseError(u *url.Error) bool {
	return u != nil && strings.EqualFold(strings.TrimSpace(u.Op), "parse")
}

func selectURLError(err, ctxCause, stopCause, stopCtxErr error) (*url.Error, bool) {
	var candidates []*url.Error
	walkErrorTreePruned(err, stopCause, stopCtxErr, func(cur error) {
		if u, ok := asNodeURLError(cur); ok && !isURLParseError(u) {
			candidates = append(candidates, u)
		}
	})
	if len(candidates) == 0 {
		return nil, false
	}
	if ctxCause != nil {
		for _, c := range candidates {
			if c.Op != "" && errorTreeIsPruned(c.Err, stopCause, stopCtxErr, ctxCause) {
				return c, true
			}
		}
		for _, c := range candidates {
			if errorTreeIsPruned(c.Err, stopCause, stopCtxErr, ctxCause) {
				return c, true
			}
		}
	}
	for _, c := range candidates {
		var ne net.Error
		if errors.As(c.Err, &ne) {
			return c, true
		}
	}
	for _, c := range candidates {
		if !errors.Is(c.Err, http.ErrSchemeMismatch) {
			return c, true
		}
	}
	return candidates[0], true
}

func walkSingleRegistryNodesPruned(err, stopCause, stopCtxErr error, fn func(error)) {
	walkErrorTreePruned(err, stopCause, stopCtxErr, func(cur error) {
		if _, isMulti := cur.(interface{ Unwrap() []error }); isMulti {
			return
		}
		if rv := reflect.ValueOf(cur); rv.IsValid() && rv.Kind() == reflect.Slice {
			return
		}
		if hasForeignStopCause(cur, stopCause, stopCtxErr) {
			return
		}
		fn(cur)
	})
}

func isCleanURLToken(s string) bool {
	return s != "" && !strings.ContainsAny(s, " \t\r\n")
}

func cutURLBeforeSuffix(s, suffix string) (string, bool) {
	rawURL, ok := strings.CutSuffix(s, suffix)
	if !ok || !isCleanURLToken(rawURL) {
		return "", false
	}
	return redactRawHTTPURL(rawURL), true
}

func parseGGCRMethodURLError(err, stopCause, stopCtxErr error) (*RegistryError, bool) {
	const (
		unexpectedStatusMarker     = ": unexpected status "
		contentLengthMarker        = ": Content-Length header "
		expectedSizeMarker         = " does not match expected size "
		missingContentLengthSuffix = ": response did not include Content-Length header"
		missingContentTypeSuffix   = ": response did not include Content-Type header"
		missingDigestSuffix        = ": response did not include Docker-Content-Digest"
		missingDigestHeaderSuffix  = ": response did not include Docker-Content-Digest header"
	)
	var matched *RegistryError
	walkSingleRegistryNodesPruned(err, stopCause, stopCtxErr, func(cur error) {
		if matched != nil {
			return
		}
		msg := cur.Error()
		if after, ok := strings.CutPrefix(msg, "GET "); ok {
			if rawURL, statusPart, hasStatus := strings.Cut(after, unexpectedStatusMarker); hasStatus && isCleanURLToken(rawURL) {
				redactedURL := redactRawHTTPURL(rawURL)
				fields := strings.Fields(statusPart)
				if len(fields) > 0 && len(fields[0]) == 3 {
					if code, convErr := strconv.Atoi(fields[0]); convErr == nil && code >= 100 && code <= 599 {
						matched = &RegistryError{
							Method:     http.MethodGet,
							URL:        redactedURL,
							StatusCode: code,
						}
						return
					}
				}
				matched = &RegistryError{
					Method: http.MethodGet,
					URL:    redactedURL,
					Err:    ErrUnexpectedHTTPStatus,
				}
				return
			}
			if rawURL, rest, hasLength := strings.Cut(after, contentLengthMarker); hasLength && isCleanURLToken(rawURL) {
				if gotRaw, wantRaw, hasSize := strings.Cut(rest, expectedSizeMarker); hasSize {
					got, gotErr := strconv.ParseInt(gotRaw, 10, 64)
					want, wantErr := strconv.ParseInt(wantRaw, 10, 64)
					if gotErr == nil && wantErr == nil {
						matched = &RegistryError{
							Method: http.MethodGet,
							URL:    redactRawHTTPURL(rawURL),
							detail: "Content-Length header " + strconv.FormatInt(got, 10) + expectedSizeMarker + strconv.FormatInt(want, 10),
						}
						return
					}
				}
			}
			if redactedURL, hasSuffix := cutURLBeforeSuffix(after, missingContentLengthSuffix); hasSuffix {
				matched = &RegistryError{
					Method: http.MethodGet,
					URL:    redactedURL,
					detail: "response did not include Content-Length header",
				}
			}
			return
		}
		if after, ok := strings.CutPrefix(msg, "HEAD "); ok {
			if redactedURL, hasSuffix := cutURLBeforeSuffix(after, missingDigestSuffix); hasSuffix {
				matched = &RegistryError{
					Method: http.MethodHead,
					URL:    redactedURL,
					detail: "response did not include Docker-Content-Digest",
				}
			} else if redactedURL, hasSuffix := cutURLBeforeSuffix(after, missingDigestHeaderSuffix); hasSuffix {
				matched = &RegistryError{
					Method: http.MethodHead,
					URL:    redactedURL,
					detail: "response did not include Docker-Content-Digest",
				}
			} else if redactedURL, hasSuffix := cutURLBeforeSuffix(after, missingContentTypeSuffix); hasSuffix {
				matched = &RegistryError{
					Method: http.MethodHead,
					URL:    redactedURL,
					detail: "response did not include Content-Type header",
				}
			}
		}
	})
	return matched, matched != nil
}

func unwrapURLErrorCausePruned(err, stopCause, stopCtxErr error) error {
	cur := err
	for cur != nil {
		if stopCause != nil && sameErrorNode(cur, stopCause) {
			return stopCtxErr
		}
		if uErr, ok := asNodeURLError(cur); ok && !isURLParseError(uErr) {
			cur = uErr.Err
			continue
		}
		break
	}
	return cur
}

func classifyStdlibURLParseReason(raw string) string {
	r := strings.TrimSpace(raw)
	switch r {
	case "missing protocol scheme":
		return "missing protocol scheme"
	case "net/url: invalid control character in URL":
		return "net/url: invalid control character in URL"
	case "empty url":
		return "empty url"
	case "invalid URI for request":
		return "invalid URI for request"
	case "first path segment in URL cannot contain colon":
		return "first path segment in URL cannot contain colon"
	case "net/url: invalid userinfo":
		return "net/url: invalid userinfo"
	case "invalid IP-literal":
		return "invalid IP-literal"
	case "missing ']' in host":
		return "missing ']' in host"
	case "number of URL query parameters exceeded limit":
		return "number of URL query parameters exceeded limit"
	case "invalid semicolon separator in query":
		return "invalid semicolon separator in query"
	}
	switch {
	case strings.HasPrefix(r, "invalid port ") && strings.HasSuffix(r, " after host"):
		return "invalid port after host"
	case strings.HasPrefix(r, "invalid host:"):
		return "invalid host"
	case strings.HasPrefix(r, "invalid URL escape "):
		return "invalid URL escape"
	case (strings.HasPrefix(r, "net/url: invalid character ") || strings.HasPrefix(r, "invalid character ")) &&
		strings.HasSuffix(r, " in host name"):
		return "invalid character in host name"
	default:
		return ""
	}
}

func safeURLParseReason(u *url.Error) string {
	if u == nil || u.Err == nil {
		return ""
	}
	return classifyStdlibURLParseReason(u.Err.Error())
}

func extractInlineURLParseReason(afterPrefix string) string {
	q1, err := strconv.QuotedPrefix(afterPrefix)
	if err != nil {
		return ""
	}
	rest, ok := strings.CutPrefix(afterPrefix[len(q1):], ": parse ")
	if !ok {
		return ""
	}
	q2, err := strconv.QuotedPrefix(rest)
	if err != nil {
		return ""
	}
	rawReason, ok := strings.CutPrefix(rest[len(q2):], ": ")
	if !ok {
		return ""
	}
	return classifyStdlibURLParseReason(rawReason)
}

func classifyRegistryProtocolLeaf(cause, stopCause, stopCtxErr error) string {
	var (
		detail         string
		urlParsePrefix string
		urlParseReason string
		parseUE        *url.Error
	)
	walkSingleRegistryNodesPruned(cause, stopCause, stopCtxErr, func(cur error) {
		if detail != "" {
			return
		}
		switch cur.(type) {
		case *json.SyntaxError, *json.UnmarshalTypeError:
			detail = cur.Error()
			return
		}
		if u, ok := asNodeURLError(cur); ok && isURLParseError(u) && parseUE == nil {
			parseUE = u
		}
		if urlParsePrefix != "" {
			return
		}
		msg := cur.Error()
		const redirectPrefix = "refusing token-server redirect to "
		if idx := strings.Index(msg, redirectPrefix+`"`); idx >= 0 {
			after := msg[idx+len(redirectPrefix):]
			if quoted, err := strconv.QuotedPrefix(after); err == nil {
				target, _ := strconv.Unquote(quoted)
				detail = redirectPrefix + strconv.Quote(redactURLToken(target))
			} else {
				detail = redirectPrefix + `"<redacted>"`
			}
			return
		}
		for _, spec := range [...]struct {
			marker string
			label  string
		}{
			{
				marker: "invalid realm in www-authenticate: parsing realm ",
				label:  `invalid realm in www-authenticate: parsing realm "<redacted>"`,
			},
			{
				marker: "parsing foreign layer URL ",
				label:  `parsing foreign layer URL "<redacted>"`,
			},
			{
				marker: "failed to parse Location header ",
				label:  `failed to parse Location header "<redacted>"`,
			},
		} {
			if idx := strings.Index(msg, spec.marker+`"`); idx >= 0 {
				urlParsePrefix = spec.label
				urlParseReason = extractInlineURLParseReason(msg[idx+len(spec.marker):])
				return
			}
		}
		if parseUE != nil {
			return
		}
		switch {
		case strings.Contains(msg, "no token in bearer response:"):
			detail = "no token in bearer response"
		case strings.Contains(msg, "malformed www-authenticate, missing realm:"):
			detail = "malformed www-authenticate, missing realm"
		case strings.Contains(msg, "failed to parse link header:"):
			detail = "failed to parse link header"
		case msg == ggcrDefaultManifestLimitError:
			detail = ggcrDefaultManifestLimitError
		case strings.HasPrefix(msg, "manifest digest: ") && strings.Contains(msg, " does not match requested digest: "):
			detail = "manifest digest mismatch"
		case strings.HasPrefix(msg, "error verifying "):
			detail = "payload verification failed"
		}
	})
	if detail != "" {
		return detail
	}
	if urlParsePrefix != "" || parseUE != nil {
		base := urlParsePrefix
		if base == "" {
			base = "invalid registry URL"
		}
		reason := safeURLParseReason(parseUE)
		if reason == "" {
			reason = urlParseReason
		}
		if reason != "" {
			return base + ": " + reason
		}
		return base
	}
	return ""
}

func redactURLToken(raw string) string {
	if redacted := redactRawHTTPURL(raw); redacted != "" {
		return redacted
	}
	return "<redacted>"
}

func redactHTTPURL(u *url.URL) string {
	if u == nil {
		return ""
	}
	if !strings.EqualFold(u.Scheme, "http") && !strings.EqualFold(u.Scheme, "https") {
		return ""
	}
	if u.Host == "" {
		return ""
	}
	return u.Redacted()
}

func redactRawHTTPURL(raw string) string {
	if strings.TrimSpace(raw) == "" {
		return ""
	}
	u, err := url.Parse(raw)
	if err != nil {
		return ""
	}
	return redactHTTPURL(u)
}

func validOCIDiagnosticCode(s string) bool {
	if len(s) == 0 || len(s) > 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		isUpper := c >= 'A' && c <= 'Z'
		isDigit := c >= '0' && c <= '9'
		if !isUpper && !isDigit && c != '_' {
			return false
		}
	}
	return true
}

// WrapRegistryReadCloser wraps a remote blob stream so mid-stream HTTP
// or network read and close failures surface as *RegistryError.
func WrapRegistryReadCloser(rc io.ReadCloser) io.ReadCloser {
	return WrapRegistryReadCloserContext(nil, rc)
}

// WrapRegistryReadCloserContext wraps a remote blob stream like
// WrapRegistryReadCloser while mapping context.Cause(ctx) to ctx.Err()
// on mid-stream read and close failures.
func WrapRegistryReadCloserContext(ctx context.Context, rc io.ReadCloser) io.ReadCloser {
	if rc == nil {
		return nil
	}
	return registryReadCloser{ctx: ctx, rc: rc}
}

type registryReadCloser struct {
	ctx context.Context
	rc  io.ReadCloser
}

func (r registryReadCloser) Read(p []byte) (int, error) {
	n, err := r.rc.Read(p)
	if err != nil && err != io.EOF {
		return n, WrapRegistryErrorContext(r.ctx, err)
	}
	return n, err
}

func (r registryReadCloser) Close() error {
	return WrapRegistryErrorContext(r.ctx, r.rc.Close())
}
