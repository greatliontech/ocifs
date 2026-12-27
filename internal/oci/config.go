package oci

import (
	"maps"
	"slices"
	"time"
)

// ConfigFile represents an OCI Image Configuration v1 JSON document.
type ConfigFile struct {
	Created      *time.Time     `json:"created,omitempty"`
	Author       string         `json:"author,omitempty"`
	Architecture string         `json:"architecture"`
	OS           string         `json:"os"`
	OSVersion    string         `json:"os.version,omitempty"`
	OSFeatures   []string       `json:"os.features,omitempty"`
	Variant      string         `json:"variant,omitempty"`
	Config       RuntimeConfig  `json:"config"`
	RootFS       RootFS         `json:"rootfs"`
	History      []HistoryEntry `json:"history,omitempty"`
}

// RuntimeConfig holds the container execution parameters inside an OCI
// Image Configuration document.
type RuntimeConfig struct {
	User         string              `json:"User,omitempty"`
	ExposedPorts map[string]struct{} `json:"ExposedPorts,omitempty"`
	Env          []string            `json:"Env,omitempty"`
	Entrypoint   []string            `json:"Entrypoint,omitempty"`
	Cmd          []string            `json:"Cmd,omitempty"`
	Volumes      map[string]struct{} `json:"Volumes,omitempty"`
	WorkingDir   string              `json:"WorkingDir,omitempty"`
	Labels       map[string]string   `json:"Labels,omitempty"`
	StopSignal   string              `json:"StopSignal,omitempty"`
	ArgsEscaped  bool                `json:"ArgsEscaped,omitempty"`
}

// RootFS holds the ordered uncompressed layer DiffIDs of an OCI image.
type RootFS struct {
	Type    string   `json:"type"`
	DiffIDs []Digest `json:"diff_ids"`
}

// HistoryEntry records one build step in an OCI Image Configuration.
type HistoryEntry struct {
	Created    *time.Time `json:"created,omitempty"`
	CreatedBy  string     `json:"created_by,omitempty"`
	Author     string     `json:"author,omitempty"`
	Comment    string     `json:"comment,omitempty"`
	EmptyLayer bool       `json:"empty_layer,omitempty"`
}

func cloneTimePtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	cp := *t
	return &cp
}

// Clone returns a deep copy of c, or nil when c is nil.
func (c *ConfigFile) Clone() *ConfigFile {
	if c == nil {
		return nil
	}
	out := &ConfigFile{
		Created:      cloneTimePtr(c.Created),
		Author:       c.Author,
		Architecture: c.Architecture,
		OS:           c.OS,
		OSVersion:    c.OSVersion,
		OSFeatures:   slices.Clone(c.OSFeatures),
		Variant:      c.Variant,
		Config: RuntimeConfig{
			User:         c.Config.User,
			ExposedPorts: maps.Clone(c.Config.ExposedPorts),
			Env:          slices.Clone(c.Config.Env),
			Entrypoint:   slices.Clone(c.Config.Entrypoint),
			Cmd:          slices.Clone(c.Config.Cmd),
			Volumes:      maps.Clone(c.Config.Volumes),
			WorkingDir:   c.Config.WorkingDir,
			Labels:       maps.Clone(c.Config.Labels),
			StopSignal:   c.Config.StopSignal,
			ArgsEscaped:  c.Config.ArgsEscaped,
		},
		RootFS: RootFS{
			Type:    c.RootFS.Type,
			DiffIDs: slices.Clone(c.RootFS.DiffIDs),
		},
	}
	if c.History != nil {
		out.History = make([]HistoryEntry, len(c.History))
		for i, h := range c.History {
			out.History[i] = HistoryEntry{
				Created:    cloneTimePtr(h.Created),
				CreatedBy:  h.CreatedBy,
				Author:     h.Author,
				Comment:    h.Comment,
				EmptyLayer: h.EmptyLayer,
			}
		}
	}
	return out
}
