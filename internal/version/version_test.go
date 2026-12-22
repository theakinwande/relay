package version

import (
	"bytes"
	"testing"
)

func withMetadata(t *testing.T, info Info) {
	t.Helper()
	old := Info{Version: Version, Commit: Commit, BuildDate: BuildDate}
	Version, Commit, BuildDate = info.Version, info.Commit, info.BuildDate
	t.Cleanup(func() {
		Version, Commit, BuildDate = old.Version, old.Commit, old.BuildDate
	})
}

func TestDefaultsAreDeterministic(t *testing.T) {
	withMetadata(t, Info{Version: "dev", Commit: "unknown", BuildDate: "unknown"})
	got := Current().String("relay-api")
	want := "relay-api version dev (commit unknown, built unknown)"
	if got != want {
		t.Fatalf("String() = %q, want %q", got, want)
	}
}

func TestInjectedMetadata(t *testing.T) {
	withMetadata(t, Info{Version: "0.1.0-rc.1", Commit: "abc1234", BuildDate: "2026-12-22T00:00:00Z"})
	got := Current().String("relay-worker")
	want := "relay-worker version 0.1.0-rc.1 (commit abc1234, built 2026-12-22T00:00:00Z)"
	if got != want {
		t.Fatalf("String() = %q, want %q", got, want)
	}
}

func TestPrintIfRequested(t *testing.T) {
	withMetadata(t, Info{Version: "0.1.0-rc.1", Commit: "abc1234", BuildDate: "2026-12-22T00:00:00Z"})
	tests := []struct {
		name    string
		args    []string
		handled bool
		output  string
	}{
		{name: "long flag", args: []string{"--version"}, handled: true, output: "relay-backup version 0.1.0-rc.1 (commit abc1234, built 2026-12-22T00:00:00Z)\n"},
		{name: "short flag", args: []string{"-version"}, handled: true, output: "relay-backup version 0.1.0-rc.1 (commit abc1234, built 2026-12-22T00:00:00Z)\n"},
		{name: "no args", args: nil, handled: false},
		{name: "subcommand", args: []string{"backup"}, handled: false},
		{name: "extra arg", args: []string{"--version", "extra"}, handled: false},
		{name: "unrelated flag", args: []string{"--help"}, handled: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var buf bytes.Buffer
			handled := PrintIfRequested(&buf, "relay-backup", tt.args)
			if handled != tt.handled {
				t.Fatalf("PrintIfRequested() = %v, want %v", handled, tt.handled)
			}
			if buf.String() != tt.output {
				t.Fatalf("output = %q, want %q", buf.String(), tt.output)
			}
		})
	}
}
