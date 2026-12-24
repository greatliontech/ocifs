package store

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"

	ggcr_transport "github.com/google/go-containerregistry/pkg/v1/remote/transport"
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
		fmt.Fprintf(&b, ": HTTP %d", e.StatusCode)
		if text := http.StatusText(e.StatusCode); text != "" {
			b.WriteByte(' ')
			b.WriteString(text)
		}
	}
	if len(e.Codes) > 0 {
		fmt.Fprintf(&b, " (%s)", strings.Join(e.Codes, ", "))
	}
	if e.Err != nil {
		b.WriteString(": ")
		b.WriteString(e.Err.Error())
	}
	if e.Method == "" && e.URL == "" && e.StatusCode <= 0 && len(e.Codes) == 0 && e.Err == nil {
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

// errUnexpectedHTTPStatus reports a foreign-layer HTTP response whose status
// line did not carry a standard 3-digit HTTP status code in [100, 599].
const errUnexpectedHTTPStatus Error = "unexpected HTTP response status"

var ggcrTruncatePrefixes = [...]string{
	"no token in bearer response:",
	"malformed www-authenticate, missing realm:",
	"failed to parse link header: missing '<' in:",
	"failed to parse link header: missing '>' in:",
}

// WrapRegistryError converts remote OCI registry and HTTP transport
// failures into *RegistryError, stripping raw HTTP bodies, request
// headers, and URL userinfo passwords while preserving bare context
// errors and underlying network/context causes.
func WrapRegistryError(err error) error {
	if err == nil {
		return nil
	}
	var existing *RegistryError
	if errors.As(err, &existing) {
		return err
	}
	if err == context.Canceled || err == context.DeadlineExceeded {
		return err
	}

	ctxCause := contextCause(err)

	var te *ggcr_transport.Error
	if errors.As(err, &te) {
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

	if foreignRE, ok := parseForeignLayerStatusError(err); ok {
		if ctxCause != nil {
			foreignRE.Err = ctxCause
		}
		return foreignRE
	}

	if uErr, ok := selectURLError(err, ctxCause); ok {
		method := strings.ToUpper(strings.TrimSpace(uErr.Op))
		redactedURL := redactRawHTTPURL(uErr.URL)
		cause := unwrapURLErrorCause(uErr.Err)
		if sanitized, changed := sanitizeGGCRLeaf(cause); changed {
			cause = sanitized
		}
		if ctxCause != nil && !errors.Is(cause, ctxCause) {
			cause = ctxCause
		}
		return &RegistryError{
			Method: method,
			URL:    redactedURL,
			Err:    cause,
		}
	}

	if sanitized, changed := sanitizeGGCRLeaf(err); changed {
		if ctxCause != nil {
			return &RegistryError{Err: ctxCause}
		}
		return &RegistryError{Err: sanitized}
	}

	return &RegistryError{Err: err}
}

// IsRegistryVerificationError reports whether err is a third-party
// registry payload verification failure (mismatched digest, size,
// Content-Length, or manifest body byte limit on an HTTP 200 response)
// rather than an HTTP status, network transport, or context error.
func IsRegistryVerificationError(err error) bool {
	if err == nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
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
	if err == nil {
		return
	}
	fn(err)
	if multi, ok := err.(interface{ Unwrap() []error }); ok {
		for _, child := range multi.Unwrap() {
			walkErrorTree(child, fn)
		}
		return
	}
	if single, ok := err.(interface{ Unwrap() error }); ok {
		walkErrorTree(single.Unwrap(), fn)
		return
	}
	if rv := reflect.ValueOf(err); rv.IsValid() && rv.Kind() == reflect.Slice {
		for i := 0; i < rv.Len(); i++ {
			elem := rv.Index(i)
			if elem.CanInterface() {
				if child, ok := elem.Interface().(error); ok {
					walkErrorTree(child, fn)
				}
			}
		}
	}
}

func isURLParseError(u *url.Error) bool {
	return u != nil && strings.EqualFold(strings.TrimSpace(u.Op), "parse")
}

func selectURLError(err error, ctxCause error) (*url.Error, bool) {
	var candidates []*url.Error
	walkErrorTree(err, func(cur error) {
		if u, ok := cur.(*url.Error); ok && !isURLParseError(u) {
			candidates = append(candidates, u)
		}
	})
	if len(candidates) == 0 {
		var uErr *url.Error
		if errors.As(err, &uErr) && !isURLParseError(uErr) {
			return uErr, true
		}
		return nil, false
	}
	if ctxCause != nil {
		for _, c := range candidates {
			if c.Op != "" && errors.Is(c.Err, ctxCause) {
				return c, true
			}
		}
		for _, c := range candidates {
			if errors.Is(c.Err, ctxCause) {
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

func parseForeignLayerStatusError(err error) (*RegistryError, bool) {
	const marker = ": unexpected status "
	var matched *RegistryError
	walkErrorTree(err, func(cur error) {
		if matched != nil {
			return
		}
		msg := cur.Error()
		if !strings.HasPrefix(msg, "GET ") {
			return
		}
		idx := strings.LastIndex(msg, marker)
		if idx <= len("GET ") {
			return
		}
		rawURL := msg[len("GET "):idx]
		redactedURL := redactRawHTTPURL(rawURL)
		statusPart := msg[idx+len(marker):]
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
			Err:    errUnexpectedHTTPStatus,
		}
	})
	return matched, matched != nil
}

func unwrapURLErrorCause(err error) error {
	cur := err
	for cur != nil {
		var uErr *url.Error
		if errors.As(cur, &uErr) && !isURLParseError(uErr) {
			cur = uErr.Err
			continue
		}
		break
	}
	return cur
}

func sanitizeGGCRLeaf(err error) (error, bool) {
	if err == nil {
		return nil, false
	}
	msg := err.Error()
	changed := false
	for _, pfx := range ggcrTruncatePrefixes {
		if idx := strings.Index(msg, pfx); idx >= 0 {
			msg = strings.TrimSpace(msg[:idx+len(pfx)-1])
			changed = true
		}
	}
	if next, urlChanged := redactURLsInText(msg); urlChanged {
		msg = next
		changed = true
	}
	redactUE := func(u *url.Error) {
		if u == nil {
			return
		}
		changed = true
		if u.URL == "" {
			return
		}
		redacted := redactURLToken(u.URL)
		if u.URL != redacted {
			msg = strings.ReplaceAll(msg, strconv.Quote(u.URL), strconv.Quote(redacted))
			if strings.Contains(u.URL, "@") || strings.Contains(u.URL, "://") {
				msg = strings.ReplaceAll(msg, u.URL, redacted)
			}
		}
	}
	sawUE := false
	walkErrorTree(err, func(cur error) {
		if u, ok := cur.(*url.Error); ok {
			sawUE = true
			redactUE(u)
		}
	})
	if !sawUE {
		var asUE *url.Error
		if errors.As(err, &asUE) {
			redactUE(asUE)
		}
	}
	if changed {
		return errors.New(msg), true
	}
	return nil, false
}

func redactURLToken(raw string) string {
	if redacted := redactRawHTTPURL(raw); redacted != "" {
		return redacted
	}
	return "<redacted>"
}

func hasURLSchemePrefix(s string) bool {
	idx := strings.Index(s, "://")
	if idx <= 0 {
		return false
	}
	for i := 0; i < idx; i++ {
		c := s[i]
		isAlpha := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		isDigit := c >= '0' && c <= '9'
		if i == 0 {
			if !isAlpha {
				return false
			}
			continue
		}
		if !isAlpha && !isDigit && c != '+' && c != '-' && c != '.' {
			return false
		}
	}
	return true
}

func isURLRunDelimiter(c byte) bool {
	switch c {
	case ' ', '\t', '\n', '\r', '"', '\'', '<', '>', '(', ')', '{', '}', ',':
		return true
	default:
		return c == 0x3b
	}
}

func redactUnquotedURLRun(token string) string {
	if idx := strings.Index(token, "://"); idx > 0 {
		schemeStart := idx
		for schemeStart > 0 {
			c := token[schemeStart-1]
			isAlpha := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
			isDigit := c >= '0' && c <= '9'
			if !isAlpha && !isDigit && c != '+' && c != '-' && c != '.' {
				break
			}
			schemeStart--
		}
		for schemeStart < idx {
			c := token[schemeStart]
			if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') {
				break
			}
			schemeStart++
		}
		if schemeStart > 0 && schemeStart < idx && !strings.Contains(token[:schemeStart], "@") {
			return token[:schemeStart] + redactURLToken(token[schemeStart:])
		}
	}
	return redactURLToken(token)
}

// redactURLsInText performs a single left-to-right pass over msg, redacting
// both double-quoted and unquoted URL tokens while leaving non-URL quoted
// diagnostic literals untouched.
func redactURLsInText(msg string) (string, bool) {
	var out strings.Builder
	changed := false
	i := 0
	for i < len(msg) {
		if msg[i] == '"' {
			end := -1
			escaped := false
			for j := i + 1; j < len(msg); j++ {
				if escaped {
					escaped = false
					continue
				}
				if msg[j] == '\\' {
					escaped = true
					continue
				}
				if msg[j] == '"' {
					end = j
					break
				}
			}
			if end < 0 {
				rem := msg[i:]
				if strings.Contains(rem, "://") || strings.Contains(rem, "@") {
					out.WriteString(strconv.Quote("<redacted>"))
					changed = true
				} else {
					out.WriteString(rem)
				}
				break
			}
			quoted := msg[i : end+1]
			unquoted, err := strconv.Unquote(quoted)
			if err != nil {
				if strings.Contains(quoted, "://") || strings.Contains(quoted, "@") {
					out.WriteString(strconv.Quote("<redacted>"))
					changed = true
				} else {
					out.WriteString(quoted)
				}
			} else if (strings.Contains(unquoted, "://") && !strings.ContainsAny(unquoted, " \t\r\n")) ||
				hasURLSchemePrefix(unquoted) ||
				(strings.HasPrefix(unquoted, "//") && strings.Contains(unquoted, "@")) {
				reQuoted := strconv.Quote(redactURLToken(unquoted))
				if reQuoted != quoted {
					changed = true
				}
				out.WriteString(reQuoted)
			} else if inner, innerChanged := redactURLsInText(unquoted); innerChanged {
				out.WriteString(strconv.Quote(inner))
				changed = true
			} else {
				out.WriteString(quoted)
			}
			i = end + 1
			continue
		}

		if isURLRunDelimiter(msg[i]) || msg[i] == '[' || msg[i] == ']' {
			out.WriteByte(msg[i])
			i++
			continue
		}

		runStart := i
		bracketDepth := 0
		for i < len(msg) {
			c := msg[i]
			if isURLRunDelimiter(c) {
				break
			}
			if c == '[' {
				if !strings.Contains(msg[runStart:i], "://") {
					break
				}
				bracketDepth++
				i++
				continue
			}
			if c == ']' {
				if bracketDepth == 0 {
					break
				}
				bracketDepth--
				i++
				continue
			}
			i++
		}
		run := msg[runStart:i]
		if strings.Contains(run, "://") || (strings.HasPrefix(run, "//") && strings.Contains(run, "@")) {
			trimEnd := len(run)
			for trimEnd > 0 && (run[trimEnd-1] == ':' || run[trimEnd-1] == '.') {
				trimEnd--
			}
			token := run[:trimEnd]
			suffix := run[trimEnd:]
			redacted := redactUnquotedURLRun(token)
			if redacted != token {
				changed = true
			}
			out.WriteString(redacted)
			out.WriteString(suffix)
		} else {
			out.WriteString(run)
		}
	}
	if !changed {
		return msg, false
	}
	return out.String(), true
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
	if rc == nil {
		return nil
	}
	return registryReadCloser{rc: rc}
}

type registryReadCloser struct {
	rc io.ReadCloser
}

func (r registryReadCloser) Read(p []byte) (int, error) {
	n, err := r.rc.Read(p)
	if err != nil && err != io.EOF {
		return n, WrapRegistryError(err)
	}
	return n, err
}

func (r registryReadCloser) Close() error {
	return WrapRegistryError(r.rc.Close())
}
