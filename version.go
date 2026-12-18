package srv

import "runtime/debug"

// Version returns the version of the running binary, for a version command,
// a log attribute or a build info metric. It is the main module's version,
// such as "v1.4.0" for a binary built by go install at that version or from
// a checkout at its tag. A binary built without one, such as from a
// checkout without a tag in older toolchains, reports its VCS revision, with
// "+dirty" when the working tree had local changes. Without either, such as
// under go run outside a repository or in tests, it returns "devel".
func Version() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "devel"
	}
	return versionOf(info)
}

func versionOf(info *debug.BuildInfo) string {
	if v := info.Main.Version; v != "" && v != "(devel)" {
		return v
	}
	var revision string
	var dirty bool
	for _, setting := range info.Settings {
		switch setting.Key {
		case "vcs.revision":
			revision = setting.Value
		case "vcs.modified":
			dirty = setting.Value == "true"
		}
	}
	switch {
	case revision == "":
		return "devel"
	case dirty:
		return revision + "+dirty"
	}
	return revision
}
