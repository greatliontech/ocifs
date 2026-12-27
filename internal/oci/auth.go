package oci

import "context"

// AuthConfig holds registry authentication credentials resolved for a
// registry or repository target.
type AuthConfig struct {
	Username      string `json:"username,omitempty"`
	Password      string `json:"password,omitempty"`
	Auth          string `json:"auth,omitempty"`
	IdentityToken string `json:"identitytoken,omitempty"`
	RegistryToken string `json:"registrytoken,omitempty"`
}

// IsZero reports whether a carries no credentials.
func (a AuthConfig) IsZero() bool {
	return a == (AuthConfig{})
}

// Keychain resolves registry credentials for a registry or
// `<registry>/<repository>` target. Returning a zero AuthConfig indicates
// anonymous access.
type Keychain interface {
	ResolveAuth(ctx context.Context, target string) (AuthConfig, error)
}
