// Package version exposes Relay build metadata injected at link time.
//
// Release builds set Version, Commit, and BuildDate with -ldflags -X. Plain
// development builds keep deterministic defaults so output never depends on
// the local clock or Git availability.
package version

import (
	"fmt"
	"io"
)

// Build metadata. Values are overridden by the linker in release builds.
var (
	Version   = "dev"
	Commit    = "unknown"
	BuildDate = "unknown"
)

// Info is the build metadata for a Relay binary.
type Info struct {
	Version   string
	Commit    string
	BuildDate string
}

// Current returns the build metadata linked into this binary.
func Current() Info {
	return Info{Version: Version, Commit: Commit, BuildDate: BuildDate}
}

// String formats metadata identically for every Relay command.
func (i Info) String(command string) string {
	return fmt.Sprintf("%s version %s (commit %s, built %s)", command, i.Version, i.Commit, i.BuildDate)
}

// PrintIfRequested writes version information when args is exactly
// "--version" or "-version". It reports whether it handled the arguments so
// callers can return before loading configuration or connecting to
// dependencies.
func PrintIfRequested(w io.Writer, command string, args []string) bool {
	if len(args) != 1 || (args[0] != "--version" && args[0] != "-version") {
		return false
	}
	fmt.Fprintln(w, Current().String(command))
	return true
}
