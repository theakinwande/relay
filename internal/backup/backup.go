// Package backup implements safe PostgreSQL backup, verification, and
// restore procedures for Relay using standard PostgreSQL client tooling.
//
// PostgreSQL remains the durable source of truth. Backups are custom-format
// pg_dump archives accompanied by a manifest containing size, SHA-256, and
// tool metadata. Restores only target an explicitly identified, empty
// database and never modify the source database.
package backup

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

const (
	ManifestVersion    = 1
	BackupFormatCustom = "custom"
	manifestMaxBytes   = 1 << 20
	timestampLayout    = "20060102T150405.000000000Z07:00"
	commandOutputLimit = 64 << 10
)

var (
	ErrBackupExists      = errors.New("backup already exists")
	ErrInvalidManifest   = errors.New("invalid backup manifest")
	ErrChecksumMismatch  = errors.New("backup checksum mismatch")
	ErrInvalidBackup     = errors.New("invalid or unreadable backup archive")
	ErrTargetNotEmpty    = errors.New("restore target database is not empty")
	ErrInvalidTarget     = errors.New("invalid restore target")
	ErrUnsupportedFormat = errors.New("unsupported backup format")
)

// Manifest describes a backup archive and its integrity metadata. It contains
// no credentials or connection URLs.
type Manifest struct {
	ManifestVersion   int       `json:"manifest_version"`
	BackupTimestamp   time.Time `json:"backup_timestamp"`
	DatabaseName      string    `json:"database_name"`
	PostgreSQLVersion string    `json:"postgresql_version"`
	BackupFile        string    `json:"backup_file"`
	BackupSizeBytes   int64     `json:"backup_size_bytes"`
	BackupSHA256      string    `json:"backup_sha256"`
	BackupFormat      string    `json:"backup_format"`
	PgDumpVersion     string    `json:"pg_dump_version"`
}

// BackupOptions configures CreateBackup. DatabaseURL is intentionally passed
// through configuration rather than a child process argument so passwords are
// never exposed in process listings.
type BackupOptions struct {
	DatabaseURL string
	BackupDir   string
	// now is injectable for deterministic tests of timestamp collisions.
	now func() time.Time
}

// BackupResult identifies a completed, atomically published backup.
type BackupResult struct {
	Manifest     Manifest
	BackupPath   string
	ManifestPath string
}

// VerifiedBackup identifies a backup that passed manifest, checksum, and
// archive verification.
type VerifiedBackup struct {
	Manifest     Manifest
	BackupPath   string
	ManifestPath string
}

// RestoreOptions configures RestoreBackup. The target database must be
// explicitly named and must be an empty database distinct from the source.
type RestoreOptions struct {
	ManifestPath       string
	TargetDatabaseURL  string
	TargetDatabaseName string
}

// CreateBackup writes a timestamped custom-format pg_dump archive and its
// manifest into BackupDir. Existing backups are never overwritten. The
// archive and manifest use restrictive permissions and atomic hard-link
// publication so a failed or interrupted dump cannot appear successful.
func CreateBackup(ctx context.Context, opts BackupOptions) (BackupResult, error) {
	now := time.Now
	if opts.now != nil {
		now = opts.now
	}
	return createBackupAt(ctx, opts, now().UTC())
}

func createBackupAt(ctx context.Context, opts BackupOptions, timestamp time.Time) (BackupResult, error) {
	dir, err := prepareBackupDir(opts.BackupDir)
	if err != nil {
		return BackupResult{}, err
	}

	conn, err := parseDatabaseURL(opts.DatabaseURL)
	if err != nil {
		return BackupResult{}, err
	}

	pgDumpPath, err := exec.LookPath("pg_dump")
	if err != nil {
		return BackupResult{}, errors.New("pg_dump not found in PATH; install PostgreSQL client tools")
	}
	pgDumpVersion, err := commandVersion(ctx, pgDumpPath, conn)
	if err != nil {
		return BackupResult{}, err
	}

	// Confirm source connectivity, server version, and the authoritative
	// database name before creating any backup artifact.
	sourceConn, err := connectPostgres(ctx, opts.DatabaseURL, conn)
	if err != nil {
		return BackupResult{}, fmt.Errorf("connect to source database: %w", err)
	}
	var databaseName, serverVersion string
	if err := sourceConn.QueryRow(ctx, `SELECT current_database(), current_setting('server_version')`).Scan(&databaseName, &serverVersion); err != nil {
		_ = sourceConn.Close(context.Background())
		return BackupResult{}, fmt.Errorf("query source database metadata: %w", conn.redactError(err))
	}
	if err := sourceConn.Close(ctx); err != nil {
		return BackupResult{}, fmt.Errorf("close source connection: %w", conn.redactError(err))
	}
	if databaseName == "" || serverVersion == "" {
		return BackupResult{}, errors.New("source database returned empty metadata")
	}

	timestamp = timestamp.UTC()
	backupFile := "relay-" + timestamp.Format(timestampLayout) + ".dump"
	manifestFile := backupFile + ".manifest.json"
	backupPath := filepath.Join(dir, backupFile)
	manifestPath := filepath.Join(dir, manifestFile)

	for _, path := range []string{backupPath, manifestPath} {
		if _, err := os.Lstat(path); err == nil {
			return BackupResult{}, fmt.Errorf("%w: %s", ErrBackupExists, path)
		} else if !errors.Is(err, os.ErrNotExist) {
			return BackupResult{}, fmt.Errorf("check destination %s: %w", path, err)
		}
	}

	// pg_dump writes to stdout; Go owns the 0600 temporary file. The archive
	// is only linked to its final name after pg_dump succeeds and hashing
	// completes, and the manifest is linked only after the archive exists.
	tmpFile, err := os.CreateTemp(dir, ".relay-dump-*.tmp")
	if err != nil {
		return BackupResult{}, fmt.Errorf("create temporary backup file: %w", err)
	}
	tmpPath := tmpFile.Name()
	cleanupTmp := true
	defer func() {
		if cleanupTmp {
			_ = tmpFile.Close()
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmpFile.Chmod(0o600); err != nil {
		return BackupResult{}, fmt.Errorf("set backup temporary file permissions: %w", err)
	}

	args := []string{"--format=custom", "--no-password"}
	stderr := &cappedBuffer{limit: commandOutputLimit}
	cmd := exec.CommandContext(ctx, pgDumpPath, args...)
	cmd.Env = conn.childEnv()
	cmd.Stdout = tmpFile
	cmd.Stderr = stderr
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return BackupResult{}, fmt.Errorf("pg_dump canceled: %w", ctx.Err())
		}
		detail := strings.TrimSpace(conn.redact(stderr.String()))
		if detail != "" {
			return BackupResult{}, fmt.Errorf("pg_dump failed: %w: %s", err, detail)
		}
		return BackupResult{}, fmt.Errorf("pg_dump failed: %w", err)
	}
	if err := tmpFile.Sync(); err != nil {
		return BackupResult{}, fmt.Errorf("sync temporary backup file: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		return BackupResult{}, fmt.Errorf("close temporary backup file: %w", err)
	}
	cleanupTmp = false
	defer func() { _ = os.Remove(tmpPath) }()

	info, err := os.Stat(tmpPath)
	if err != nil {
		return BackupResult{}, fmt.Errorf("stat temporary backup file: %w", err)
	}
	if info.Size() <= 0 {
		return BackupResult{}, errors.New("pg_dump produced an empty archive")
	}
	sum, err := sha256File(tmpPath)
	if err != nil {
		return BackupResult{}, err
	}

	manifest := Manifest{
		ManifestVersion:   ManifestVersion,
		BackupTimestamp:   timestamp,
		DatabaseName:      databaseName,
		PostgreSQLVersion: serverVersion,
		BackupFile:        backupFile,
		BackupSizeBytes:   info.Size(),
		BackupSHA256:      sum,
		BackupFormat:      BackupFormatCustom,
		PgDumpVersion:     pgDumpVersion,
	}
	if err := validateManifest(manifest); err != nil {
		return BackupResult{}, fmt.Errorf("generated manifest is invalid: %w", err)
	}
	manifestBytes, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return BackupResult{}, fmt.Errorf("encode backup manifest: %w", err)
	}
	manifestBytes = append(manifestBytes, '\n')

	if err := publishFileExclusive(tmpPath, backupPath, 0o600); err != nil {
		return BackupResult{}, fmt.Errorf("publish backup archive: %w", err)
	}
	if err := writeFileExclusive(dir, manifestFile, manifestBytes, 0o600); err != nil {
		_ = os.Remove(backupPath)
		return BackupResult{}, fmt.Errorf("publish backup manifest: %w", err)
	}
	return BackupResult{Manifest: manifest, BackupPath: backupPath, ManifestPath: manifestPath}, nil
}

// VerifyBackup validates the manifest, checks the archive size and SHA-256,
// and confirms PostgreSQL tooling can parse the archive TOC. It never connects
// to or modifies any database.
func VerifyBackup(ctx context.Context, manifestPath string) (VerifiedBackup, error) {
	manifest, manifestAbs, err := loadManifest(manifestPath)
	if err != nil {
		return VerifiedBackup{}, err
	}
	backupPath := filepath.Join(filepath.Dir(manifestAbs), manifest.BackupFile)

	info, err := os.Lstat(backupPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return VerifiedBackup{}, fmt.Errorf("%w: backup file %s does not exist", ErrInvalidBackup, manifest.BackupFile)
		}
		return VerifiedBackup{}, fmt.Errorf("inspect backup file %s: %w", manifest.BackupFile, err)
	}
	if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
		return VerifiedBackup{}, fmt.Errorf("%w: backup file %s is not a regular file", ErrInvalidBackup, manifest.BackupFile)
	}
	if info.Size() != manifest.BackupSizeBytes {
		return VerifiedBackup{}, fmt.Errorf("%w: backup size %d does not match manifest %d", ErrInvalidBackup, info.Size(), manifest.BackupSizeBytes)
	}
	if info.Size() <= 0 {
		return VerifiedBackup{}, fmt.Errorf("%w: backup file is empty", ErrInvalidBackup)
	}
	sum, err := sha256File(backupPath)
	if err != nil {
		return VerifiedBackup{}, err
	}
	if sum != manifest.BackupSHA256 {
		return VerifiedBackup{}, fmt.Errorf("%w: expected %s, got %s", ErrChecksumMismatch, manifest.BackupSHA256, sum)
	}
	if err := listArchive(ctx, backupPath); err != nil {
		return VerifiedBackup{}, err
	}
	return VerifiedBackup{Manifest: manifest, BackupPath: backupPath, ManifestPath: manifestAbs}, nil
}

// RestoreBackup verifies the backup, confirms the explicitly named target
// database is reachable and empty, then restores into it with pg_restore.
// It never drops or cleans the target and never accepts a target equal to a
// non-empty source database.
func RestoreBackup(ctx context.Context, opts RestoreOptions) (VerifiedBackup, error) {
	targetName := strings.TrimSpace(opts.TargetDatabaseName)
	if targetName == "" {
		return VerifiedBackup{}, fmt.Errorf("%w: target database name is required", ErrInvalidTarget)
	}
	targetConn, err := parseDatabaseURL(opts.TargetDatabaseURL)
	if err != nil {
		return VerifiedBackup{}, fmt.Errorf("%w: %v", ErrInvalidTarget, err)
	}
	if targetConn.database != targetName {
		return VerifiedBackup{}, fmt.Errorf("%w: target database name %q does not match configured target URL", ErrInvalidTarget, targetName)
	}

	// Verify checksum and archive readability before connecting to the target.
	verified, err := VerifyBackup(ctx, opts.ManifestPath)
	if err != nil {
		return VerifiedBackup{}, err
	}

	pgRestorePath, err := exec.LookPath("pg_restore")
	if err != nil {
		return VerifiedBackup{}, errors.New("pg_restore not found in PATH; install PostgreSQL client tools")
	}

	targetCheck, err := connectPostgres(ctx, opts.TargetDatabaseURL, targetConn)
	if err != nil {
		return VerifiedBackup{}, fmt.Errorf("%w: connect to target database: %v", ErrInvalidTarget, err)
	}
	var currentDB string
	if err := targetCheck.QueryRow(ctx, `SELECT current_database()`).Scan(&currentDB); err != nil {
		_ = targetCheck.Close(context.Background())
		return VerifiedBackup{}, fmt.Errorf("%w: query target database: %v", ErrInvalidTarget, targetConn.redactError(err))
	}
	if currentDB != targetName {
		_ = targetCheck.Close(context.Background())
		return VerifiedBackup{}, fmt.Errorf("%w: connected database %q does not match requested target %q", ErrInvalidTarget, currentDB, targetName)
	}
	var objectCount int64
	if err := targetCheck.QueryRow(ctx, `
		SELECT
			(SELECT COUNT(*)
			 FROM pg_class c
			 JOIN pg_namespace n ON n.oid = c.relnamespace
			 WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
			   AND n.nspname NOT LIKE 'pg_toast%'
			   AND n.nspname NOT LIKE 'pg_temp_%'
			   AND c.relkind IN ('r', 'p', 'v', 'm', 'S', 'f'))
			+
			(SELECT COUNT(*)
			 FROM pg_namespace n
			 WHERE n.nspname NOT IN ('pg_catalog', 'information_schema', 'public')
			   AND n.nspname NOT LIKE 'pg_toast%'
			   AND n.nspname NOT LIKE 'pg_temp_%')
	`).Scan(&objectCount); err != nil {
		_ = targetCheck.Close(context.Background())
		return VerifiedBackup{}, fmt.Errorf("%w: inspect target database: %v", ErrInvalidTarget, targetConn.redactError(err))
	}
	if err := targetCheck.Close(ctx); err != nil {
		return VerifiedBackup{}, fmt.Errorf("%w: close target check connection: %v", ErrInvalidTarget, targetConn.redactError(err))
	}
	if objectCount > 0 {
		return VerifiedBackup{}, fmt.Errorf("%w: target database %q contains %d user objects; refusing to overwrite", ErrTargetNotEmpty, targetName, objectCount)
	}

	args := []string{
		"--no-password",
		"--no-owner",
		"--no-privileges",
		"--single-transaction",
		"--exit-on-error",
		"--dbname", targetName,
		verified.BackupPath,
	}
	stderr := &cappedBuffer{limit: commandOutputLimit}
	cmd := exec.CommandContext(ctx, pgRestorePath, args...)
	cmd.Env = targetConn.childEnv()
	cmd.Stdout = io.Discard
	cmd.Stderr = stderr
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return VerifiedBackup{}, fmt.Errorf("pg_restore canceled: %w", ctx.Err())
		}
		detail := strings.TrimSpace(targetConn.redact(stderr.String()))
		if detail != "" {
			return VerifiedBackup{}, fmt.Errorf("pg_restore failed: %w: %s", err, detail)
		}
		return VerifiedBackup{}, fmt.Errorf("pg_restore failed: %w", err)
	}

	targetAfter, err := connectPostgres(ctx, opts.TargetDatabaseURL, targetConn)
	if err != nil {
		return VerifiedBackup{}, fmt.Errorf("connect to restored database: %v", err)
	}
	defer func() { _ = targetAfter.Close(context.Background()) }()
	var restoredObjects int64
	if err := targetAfter.QueryRow(ctx, `
		SELECT COUNT(*)
		FROM pg_class c
		JOIN pg_namespace n ON n.oid = c.relnamespace
		WHERE n.nspname NOT IN ('pg_catalog', 'information_schema')
		  AND n.nspname NOT LIKE 'pg_toast%'
		  AND n.nspname NOT LIKE 'pg_temp_%'
		  AND c.relkind IN ('r', 'p', 'v', 'm', 'S', 'f')
	`).Scan(&restoredObjects); err != nil {
		return VerifiedBackup{}, fmt.Errorf("verify restored database: %v", targetConn.redactError(err))
	}
	if restoredObjects == 0 {
		return VerifiedBackup{}, fmt.Errorf("%w: restored database contains no user objects", ErrInvalidBackup)
	}
	return verified, nil
}

func prepareBackupDir(dir string) (string, error) {
	if strings.TrimSpace(dir) == "" {
		return "", errors.New("backup directory is required")
	}
	abs, err := filepath.Abs(dir)
	if err != nil {
		return "", fmt.Errorf("resolve backup directory: %w", err)
	}
	info, err := os.Lstat(abs)
	if errors.Is(err, os.ErrNotExist) {
		if err := os.MkdirAll(abs, 0o700); err != nil {
			return "", fmt.Errorf("create backup directory: %w", err)
		}
		if err := os.Chmod(abs, 0o700); err != nil {
			return "", fmt.Errorf("secure backup directory permissions: %w", err)
		}
		return abs, nil
	}
	if err != nil {
		return "", fmt.Errorf("inspect backup directory: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return "", errors.New("backup directory must be a real directory, not a symlink or file")
	}
	if info.Mode().Perm()&0o077 != 0 {
		return "", fmt.Errorf("backup directory %s has permissions %04o; must not be accessible by group or others (expected 0700)", abs, info.Mode().Perm())
	}
	if info.Mode().Perm()&0o200 == 0 {
		return "", fmt.Errorf("backup directory %s is not writable by its owner", abs)
	}
	return abs, nil
}

func loadManifest(manifestPath string) (Manifest, string, error) {
	if strings.TrimSpace(manifestPath) == "" {
		return Manifest{}, "", fmt.Errorf("%w: manifest path is required", ErrInvalidManifest)
	}
	abs, err := filepath.Abs(manifestPath)
	if err != nil {
		return Manifest{}, "", fmt.Errorf("%w: resolve manifest path", ErrInvalidManifest)
	}
	info, err := os.Lstat(abs)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return Manifest{}, "", fmt.Errorf("%w: manifest file does not exist", ErrInvalidManifest)
		}
		return Manifest{}, "", fmt.Errorf("%w: inspect manifest: %v", ErrInvalidManifest, err)
	}
	if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
		return Manifest{}, "", fmt.Errorf("%w: manifest must be a regular file", ErrInvalidManifest)
	}
	if info.Size() <= 0 || info.Size() > manifestMaxBytes {
		return Manifest{}, "", fmt.Errorf("%w: manifest size %d is outside allowed bounds", ErrInvalidManifest, info.Size())
	}
	data, err := os.ReadFile(abs)
	if err != nil {
		return Manifest{}, "", fmt.Errorf("%w: read manifest: %v", ErrInvalidManifest, err)
	}
	var manifest Manifest
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&manifest); err != nil {
		return Manifest{}, "", fmt.Errorf("%w: parse manifest: %v", ErrInvalidManifest, err)
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		return Manifest{}, "", fmt.Errorf("%w: manifest contains trailing data", ErrInvalidManifest)
	}
	if err := validateManifest(manifest); err != nil {
		return Manifest{}, "", err
	}
	return manifest, abs, nil
}

func validateManifest(m Manifest) error {
	if m.ManifestVersion != ManifestVersion {
		return fmt.Errorf("%w: unsupported manifest version %d", ErrInvalidManifest, m.ManifestVersion)
	}
	if m.BackupTimestamp.IsZero() {
		return fmt.Errorf("%w: backup_timestamp is required", ErrInvalidManifest)
	}
	if _, offset := m.BackupTimestamp.Zone(); offset != 0 {
		return fmt.Errorf("%w: backup_timestamp must be UTC", ErrInvalidManifest)
	}
	if strings.TrimSpace(m.DatabaseName) == "" || strings.ContainsAny(m.DatabaseName, "\x00\r\n") {
		return fmt.Errorf("%w: database_name is invalid", ErrInvalidManifest)
	}
	if strings.TrimSpace(m.PostgreSQLVersion) == "" {
		return fmt.Errorf("%w: postgresql_version is required", ErrInvalidManifest)
	}
	if m.BackupFile == "" || filepath.Base(m.BackupFile) != m.BackupFile ||
		m.BackupFile == "." || m.BackupFile == ".." ||
		strings.ContainsAny(m.BackupFile, "/\\\x00\r\n") {
		return fmt.Errorf("%w: backup_file must be a safe base filename", ErrInvalidManifest)
	}
	if m.BackupSizeBytes <= 0 {
		return fmt.Errorf("%w: backup_size_bytes must be positive", ErrInvalidManifest)
	}
	if len(m.BackupSHA256) != 64 || strings.ToLower(m.BackupSHA256) != m.BackupSHA256 {
		return fmt.Errorf("%w: backup_sha256 must be a lowercase 64-character hex digest", ErrInvalidManifest)
	}
	if _, err := hex.DecodeString(m.BackupSHA256); err != nil {
		return fmt.Errorf("%w: backup_sha256 is not valid hex", ErrInvalidManifest)
	}
	if m.BackupFormat != BackupFormatCustom {
		return fmt.Errorf("%w: %s", ErrUnsupportedFormat, m.BackupFormat)
	}
	if strings.TrimSpace(m.PgDumpVersion) == "" {
		return fmt.Errorf("%w: pg_dump_version is required", ErrInvalidManifest)
	}
	return nil
}

func sha256File(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("open backup file for checksum: %w", err)
	}
	defer func() { _ = f.Close() }()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", fmt.Errorf("hash backup file: %w", err)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// publishFileExclusive atomically publishes srcPath at destPath without
// overwriting an existing destination.
func publishFileExclusive(srcPath, destPath string, perm os.FileMode) error {
	if err := os.Chmod(srcPath, perm); err != nil {
		return fmt.Errorf("set published file permissions: %w", err)
	}
	if err := os.Link(srcPath, destPath); err != nil {
		if errors.Is(err, os.ErrExist) {
			return fmt.Errorf("%w: %s", ErrBackupExists, destPath)
		}
		return err
	}
	return nil
}

func writeFileExclusive(dir, name string, data []byte, perm os.FileMode) error {
	tmp, err := os.CreateTemp(dir, ".relay-meta-*.tmp")
	if err != nil {
		return fmt.Errorf("create temporary file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = tmp.Close()
			_ = os.Remove(tmpPath)
		}
	}()
	if err := tmp.Chmod(perm); err != nil {
		return fmt.Errorf("set temporary file permissions: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		return fmt.Errorf("write temporary file: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		return fmt.Errorf("sync temporary file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temporary file: %w", err)
	}
	cleanup = false
	defer func() { _ = os.Remove(tmpPath) }()
	destPath := filepath.Join(dir, name)
	if err := publishFileExclusive(tmpPath, destPath, perm); err != nil {
		return err
	}
	return nil
}

func commandVersion(ctx context.Context, tool string, conn pgConn) (string, error) {
	stderr := &cappedBuffer{limit: commandOutputLimit}
	cmd := exec.CommandContext(ctx, tool, "--version")
	cmd.Env = conn.childEnv()
	cmd.Stderr = stderr
	out, err := cmd.Output()
	if err != nil {
		detail := strings.TrimSpace(conn.redact(stderr.String()))
		if detail != "" {
			return "", fmt.Errorf("%s --version failed: %w: %s", filepath.Base(tool), err, detail)
		}
		return "", fmt.Errorf("%s --version failed: %w", filepath.Base(tool), err)
	}
	version := strings.TrimSpace(string(out))
	if version == "" {
		return "", fmt.Errorf("%s --version returned no output", filepath.Base(tool))
	}
	return version, nil
}

func listArchive(ctx context.Context, archivePath string) error {
	pgRestorePath, err := exec.LookPath("pg_restore")
	if err != nil {
		return errors.New("pg_restore not found in PATH; install PostgreSQL client tools")
	}
	cmd := exec.CommandContext(ctx, pgRestorePath, "--list", archivePath)
	cmd.Env = isolatedPGEnv()
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return fmt.Errorf("read pg_restore listing: %w", err)
	}
	stderr := &cappedBuffer{limit: commandOutputLimit}
	cmd.Stderr = stderr
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start pg_restore --list: %w", err)
	}

	var sawHeader, sawEntry bool
	scanner := bufio.NewScanner(stdout)
	scanner.Buffer(make([]byte, 0, 4096), 1<<20)
	for scanner.Scan() {
		trimmed := strings.TrimSpace(scanner.Text())
		if strings.HasPrefix(trimmed, "; Archive created at") {
			sawHeader = true
		} else if trimmed != "" && !strings.HasPrefix(trimmed, ";") {
			sawEntry = true
		}
	}
	scanErr := scanner.Err()
	// Drain any remaining output so pg_restore cannot block on a full pipe
	// when the scanner stops early because of an error or line limit.
	_, _ = io.Copy(io.Discard, stdout)
	if scanErr != nil {
		_ = cmd.Wait()
		return fmt.Errorf("%w: read archive listing: %v", ErrInvalidBackup, scanErr)
	}
	if err := cmd.Wait(); err != nil {
		detail := strings.TrimSpace(stderr.String())
		if detail != "" {
			return fmt.Errorf("%w: pg_restore --list failed: %v: %s", ErrInvalidBackup, err, detail)
		}
		return fmt.Errorf("%w: pg_restore --list failed: %v", ErrInvalidBackup, err)
	}
	if !sawHeader || !sawEntry {
		return fmt.Errorf("%w: archive listing is incomplete", ErrInvalidBackup)
	}
	return nil
}

type cappedBuffer struct {
	buf       bytes.Buffer
	limit     int
	truncated bool
}

func (b *cappedBuffer) Write(p []byte) (int, error) {
	orig := len(p)
	if b.limit > 0 && b.buf.Len() < b.limit {
		remaining := b.limit - b.buf.Len()
		if len(p) > remaining {
			p = p[:remaining]
			b.truncated = true
		}
		_, _ = b.buf.Write(p)
	} else if len(p) > 0 && b.limit > 0 {
		b.truncated = true
	}
	return orig, nil
}

func (b *cappedBuffer) String() string {
	s := b.buf.String()
	if b.truncated {
		s += "...(truncated)"
	}
	return s
}
