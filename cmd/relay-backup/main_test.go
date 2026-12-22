package main

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
)

func envLookup(values map[string]string) lookupEnvFunc {
	return func(name string) (string, bool) {
		value, ok := values[name]
		return value, ok
	}
}

func TestRunRejectsMissingConfiguration(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name string
		args []string
		env  map[string]string
	}{
		{"no subcommand", nil, nil},
		{"unknown subcommand", []string{"explode"}, nil},
		{"backup missing database url", []string{"backup"}, map[string]string{"BACKUP_DIR": "/tmp/backups"}},
		{"backup missing backup dir", []string{"backup"}, map[string]string{"DATABASE_URL": "postgres://relay:pass@localhost/relay"}},
		{"backup unexpected argument", []string{"backup", "extra"}, nil},
		{"verify missing manifest", []string{"verify"}, nil},
		{"verify too many arguments", []string{"verify", "a", "b"}, nil},
		{"restore missing manifest", []string{"restore"}, map[string]string{
			"RESTORE_DATABASE_URL":  "postgres://relay:pass@localhost/restored",
			"RESTORE_DATABASE_NAME": "restored",
		}},
		{"restore missing target url", []string{"restore"}, map[string]string{
			"BACKUP_MANIFEST":       "/tmp/manifest.json",
			"RESTORE_DATABASE_NAME": "restored",
		}},
		{"restore missing target name", []string{"restore", "/tmp/manifest.json"}, map[string]string{
			"RESTORE_DATABASE_URL": "postgres://relay:pass@localhost/restored",
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := run(ctx, tc.args, envLookup(tc.env)); err == nil {
				t.Fatal("run succeeded, want configuration error")
			}
		})
	}
}

func TestRunSanitizesDatabaseURLError(t *testing.T) {
	secret := "do-not-print-this-password"
	err := run(context.Background(), []string{"backup"}, envLookup(map[string]string{
		"DATABASE_URL": "postgres://relay:" + secret + "@localhost/relay?unsupported=1",
		"BACKUP_DIR":   filepath.Join(t.TempDir(), "backups"),
	}))
	if err == nil {
		t.Fatal("run succeeded with unsupported URL parameter")
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatalf("error leaked password: %v", err)
	}
}

func TestRunVerifyMissingManifest(t *testing.T) {
	err := run(context.Background(), []string{"verify"}, envLookup(map[string]string{
		"BACKUP_MANIFEST": filepath.Join(t.TempDir(), "missing.json"),
	}))
	if err == nil {
		t.Fatal("verify succeeded for missing manifest")
	}
}
