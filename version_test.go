package srv

import (
	"runtime/debug"
	"testing"
)

func TestVersionOf(t *testing.T) {
	vcs := func(revision, modified string) []debug.BuildSetting {
		return []debug.BuildSetting{
			{Key: "vcs", Value: "git"},
			{Key: "vcs.revision", Value: revision},
			{Key: "vcs.modified", Value: modified},
		}
	}
	for _, tc := range []struct {
		name     string
		version  string
		settings []debug.BuildSetting
		want     string
	}{
		{"module version", "v1.4.0", vcs("4f2a9c1", "true"), "v1.4.0"},
		{"pseudo-version", "v0.0.0-20261218120000-4f2a9c1e0b7d+dirty", nil, "v0.0.0-20261218120000-4f2a9c1e0b7d+dirty"},
		{"clean revision", "(devel)", vcs("4f2a9c1", "false"), "4f2a9c1"},
		{"dirty revision", "", vcs("4f2a9c1", "true"), "4f2a9c1+dirty"},
		{"nothing", "(devel)", nil, "devel"},
		{"empty", "", nil, "devel"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := &debug.BuildInfo{Main: debug.Module{Path: "example.com/orders", Version: tc.version}, Settings: tc.settings}
			if got := versionOf(info); got != tc.want {
				t.Fatalf("versionOf = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestVersion(t *testing.T) {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		t.Skip("no build info")
	}
	if got, want := Version(), versionOf(info); got != want || got == "" {
		t.Fatalf("Version = %q, want %q", got, want)
	}
}
