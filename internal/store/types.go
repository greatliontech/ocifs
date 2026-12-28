package store

import "github.com/greatliontech/ocifs/internal/oci"

// Error is an immutable sentinel error returned by package store.
type Error = oci.Error

// PullPolicy controls when resolution and acquisition consult a remote
// registry (store.md REQ-store-pull-policy). A store configured with
// PullNever refuses any per-call pull policy stronger than PullNever
// with PolicyHeldAtNever.
type PullPolicy int

func (s PullPolicy) String() string {
	switch s {
	case PullIfNotPresent:
		return "IfNotPresent"
	case PullAlways:
		return "Always"
	case PullNever:
		return "Never"
	case pullPolicyUnset:
		return "Unset"
	default:
		return "Unknown"
	}
}

const (
	// pullPolicyUnset is the zero value, what a Config that names no
	// policy carries. Construction refuses it.
	pullPolicyUnset PullPolicy = iota
	PullIfNotPresent
	PullAlways
	PullNever
)
