package backup

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestParseDatabaseURLUsesLibpqEnvironment(t *testing.T) {
	t.Setenv("PGHOST", "ambient-host")
	t.Setenv("PGPASSWORD", "ambient-password")
	t.Setenv("DATABASE_URL", "postgres://ambient/secret")

	conn, err := parseDatabaseURL("postgres://relay:p%24%24word@db.example:5433/relay?sslmode=require&connect_timeout=5")
	if err != nil {
		t.Fatalf("parseDatabaseURL: %v", err)
	}
	if conn.database != "relay" || conn.host != "db.example" || conn.port != "5433" || conn.user != "relay" {
		t.Fatalf("unexpected parsed connection: %+v", conn)
	}
	if conn.password != "p$$word" {
		t.Fatalf("password was not URL-decoded: %q", conn.password)
	}
	if strings.Contains(conn.safeURL, "p$$word") || strings.Contains(conn.safeURL, "p%24%24word") {
		t.Fatalf("safe URL leaked password: %q", conn.safeURL)
	}

	env := conn.childEnv()
	values := make(map[string][]string)
	for _, entry := range env {
		key, value, ok := strings.Cut(entry, "=")
		if ok {
			values[key] = append(values[key], value)
		}
	}
	want := map[string]string{
		"PGHOST":            "db.example",
		"PGPORT":            "5433",
		"PGUSER":            "relay",
		"PGPASSWORD":        "p$$word",
		"PGDATABASE":        "relay",
		"PGSSLMODE":         "require",
		"PGCONNECT_TIMEOUT": "5",
	}
	for key, value := range want {
		got := values[key]
		if len(got) != 1 || got[0] != value {
			t.Errorf("%s = %v, want [%q]", key, got, value)
		}
	}
	if _, ok := values["DATABASE_URL"]; ok {
		t.Error("child environment retained DATABASE_URL")
	}

	redacted := conn.redact("failed for postgres://relay:p%24%24word@db.example:5433/relay with p$$word and p%24%24word")
	if strings.Contains(redacted, "p$$word") || strings.Contains(redacted, "p%24%24word") {
		t.Fatalf("redaction leaked password: %q", redacted)
	}
}

func TestParseDatabaseURLRejectsInvalidInputs(t *testing.T) {
	cases := []string{
		"",
		"not a url",
		"http://user:pass@localhost/db",
		"postgres://user:pass@localhost/",
		"postgres://user:pass@localhost/db/extra",
		"postgres://user:pass@localhost/db#fragment",
		"postgres://user:pass@localhost/db?unknown=1",
		"postgres://user:pass@localhost/db?sslmode=disable&sslmode=require",
		"postgres://user:pass@localhost/db?sslmode=disable%0Ainjected",
	}
	for _, input := range cases {
		if _, err := parseDatabaseURL(input); err == nil {
			t.Errorf("parseDatabaseURL(%q) succeeded, want error", input)
		}
	}
}

func TestPrepareBackupDirPermissionsAndSymlinks(t *testing.T) {
	base := t.TempDir()

	created := filepath.Join(base, "created")
	if _, err := prepareBackupDir(created); err != nil {
		t.Fatalf("prepare new dir: %v", err)
	}
	info, err := os.Stat(created)
	if err != nil {
		t.Fatalf("stat created dir: %v", err)
	}
	if info.Mode().Perm() != 0o700 {
		t.Fatalf("created dir mode = %04o, want 0700", info.Mode().Perm())
	}

	loose := filepath.Join(base, "loose")
	if err := os.Mkdir(loose, 0o755); err != nil {
		t.Fatalf("mkdir loose: %v", err)
	}
	if err := os.Chmod(loose, 0o755); err != nil {
		t.Fatalf("chmod loose: %v", err)
	}
	if _, err := prepareBackupDir(loose); err == nil {
		t.Fatal("prepareBackupDir accepted group/world-readable directory")
	}

	target := filepath.Join(base, "real")
	if err := os.Mkdir(target, 0o700); err != nil {
		t.Fatalf("mkdir target: %v", err)
	}
	link := filepath.Join(base, "link")
	if err := os.Symlink(target, link); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	if _, err := prepareBackupDir(link); err == nil {
		t.Fatal("prepareBackupDir accepted symlink directory")
	}
}

func TestValidateManifest(t *testing.T) {
	valid := Manifest{
		ManifestVersion:   ManifestVersion,
		BackupTimestamp:   time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC),
		DatabaseName:      "relay",
		PostgreSQLVersion: "16.16",
		BackupFile:        "relay-20260102T030405.000000000Z.dump",
		BackupSizeBytes:   42,
		BackupSHA256:      strings.Repeat("a", 64),
		BackupFormat:      BackupFormatCustom,
		PgDumpVersion:     "pg_dump (PostgreSQL) 16.16",
	}
	if err := validateManifest(valid); err != nil {
		t.Fatalf("validateManifest(valid): %v", err)
	}

	mutations := []struct {
		name   string
		mutate func(*Manifest)
		want   error
	}{
		{"wrong version", func(m *Manifest) { m.ManifestVersion = 2 }, ErrInvalidManifest},
		{"zero timestamp", func(m *Manifest) { m.BackupTimestamp = time.Time{} }, ErrInvalidManifest},
		{"non-UTC timestamp", func(m *Manifest) {
			m.BackupTimestamp = time.Date(2026, 1, 2, 3, 4, 5, 0, time.FixedZone("x", 3600))
		}, ErrInvalidManifest},
		{"empty database", func(m *Manifest) { m.DatabaseName = "" }, ErrInvalidManifest},
		{"empty server version", func(m *Manifest) { m.PostgreSQLVersion = "" }, ErrInvalidManifest},
		{"path traversal", func(m *Manifest) { m.BackupFile = "../relay.dump" }, ErrInvalidManifest},
		{"slash in filename", func(m *Manifest) { m.BackupFile = "dir/relay.dump" }, ErrInvalidManifest},
		{"non-positive size", func(m *Manifest) { m.BackupSizeBytes = 0 }, ErrInvalidManifest},
		{"uppercase sha", func(m *Manifest) { m.BackupSHA256 = strings.Repeat("A", 64) }, ErrInvalidManifest},
		{"bad sha hex", func(m *Manifest) { m.BackupSHA256 = strings.Repeat("z", 64) }, ErrInvalidManifest},
		{"unsupported format", func(m *Manifest) { m.BackupFormat = "plain" }, ErrUnsupportedFormat},
		{"empty pg_dump version", func(m *Manifest) { m.PgDumpVersion = "" }, ErrInvalidManifest},
	}
	for _, tc := range mutations {
		manifest := valid
		tc.mutate(&manifest)
		err := validateManifest(manifest)
		if !errors.Is(err, tc.want) {
			t.Errorf("%s: error = %v, want %v", tc.name, err, tc.want)
		}
	}
}

func TestWriteFileExclusiveDoesNotOverwrite(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := writeFileExclusive(dir, "manifest.json", []byte("first"), 0o600); err != nil {
		t.Fatalf("first write: %v", err)
	}
	err := writeFileExclusive(dir, "manifest.json", []byte("second"), 0o600)
	if !errors.Is(err, ErrBackupExists) {
		t.Fatalf("second write error = %v, want ErrBackupExists", err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != "first" {
		t.Fatalf("existing file was overwritten: %q", data)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("leftover temporary files after failed write: %v", entries)
	}
}
