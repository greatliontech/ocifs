package store

import (
	"net"
	"strings"

	v1 "github.com/google/go-containerregistry/pkg/v1"
)

// LocalRegistry is the reserved local repository namespace: ocifs
// never consults the network for a reference under it, whatever the
// surrounding DNS makes of the name (REQ-store-local-images).
const LocalRegistry = "ocifs.local"

// LocalRef renders a committed image's digest as an acquirable
// reference under the local namespace.
func LocalRef(h v1.Hash) string {
	return LocalRegistry + "/commits@" + h.String()
}

// IsLocalRegistry reports whether registry names the reserved
// ocifs.local namespace across case variants, optional ports,
// bracketed hosts, and trailing DNS dots.
func IsLocalRegistry(registry string) bool {
	host := strings.TrimSpace(registry)
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	} else if strings.HasPrefix(host, "[") && strings.HasSuffix(host, "]") {
		host = host[1 : len(host)-1]
	} else if !strings.Contains(host, "]") && strings.Count(host, ":") == 1 {
		host, _, _ = strings.Cut(host, ":")
	}
	host = strings.TrimRight(host, ".")
	return strings.EqualFold(host, LocalRegistry)
}
