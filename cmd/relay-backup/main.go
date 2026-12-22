// Command relay-backup creates, verifies, and restores Relay PostgreSQL
// backups. It is a standalone one-shot tool intended to be run manually or by
// an external cron/CI scheduler; it does not run as part of the API, worker, or
// scheduler processes.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/theakinwande/relay/internal/backup"
	"github.com/theakinwande/relay/internal/version"
)

func main() {
	if version.PrintIfRequested(os.Stdout, "relay-backup", os.Args[1:]) {
		return
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:], os.LookupEnv); err != nil {
		fmt.Fprintln(os.Stderr, "relay-backup:", err)
		os.Exit(1)
	}
}

type lookupEnvFunc func(string) (string, bool)

func run(ctx context.Context, args []string, lookup lookupEnvFunc) error {
	if len(args) < 1 {
		return usageError()
	}
	env := func(name string) string {
		value, _ := lookup(name)
		return strings.TrimSpace(value)
	}

	switch args[0] {
	case "backup":
		if len(args) != 1 {
			return usageError()
		}
		databaseURL := env("DATABASE_URL")
		if databaseURL == "" {
			return errors.New("DATABASE_URL is required")
		}
		backupDir := env("BACKUP_DIR")
		if backupDir == "" {
			return errors.New("BACKUP_DIR is required")
		}
		result, err := backup.CreateBackup(ctx, backup.BackupOptions{
			DatabaseURL: databaseURL,
			BackupDir:   backupDir,
		})
		if err != nil {
			return err
		}
		return printJSON(struct {
			BackupPath   string          `json:"backup_path"`
			ManifestPath string          `json:"manifest_path"`
			Manifest     backup.Manifest `json:"manifest"`
		}{
			BackupPath:   result.BackupPath,
			ManifestPath: result.ManifestPath,
			Manifest:     result.Manifest,
		})

	case "verify":
		manifestPath := ""
		if len(args) == 2 {
			manifestPath = args[1]
		} else if len(args) == 1 {
			manifestPath = env("BACKUP_MANIFEST")
		} else {
			return usageError()
		}
		if manifestPath == "" {
			return errors.New("manifest path argument or BACKUP_MANIFEST is required")
		}
		verified, err := backup.VerifyBackup(ctx, manifestPath)
		if err != nil {
			return err
		}
		return printJSON(struct {
			BackupPath   string          `json:"backup_path"`
			ManifestPath string          `json:"manifest_path"`
			Verified     bool            `json:"verified"`
			Manifest     backup.Manifest `json:"manifest"`
		}{
			BackupPath:   verified.BackupPath,
			ManifestPath: verified.ManifestPath,
			Verified:     true,
			Manifest:     verified.Manifest,
		})

	case "restore":
		manifestPath := ""
		if len(args) == 2 {
			manifestPath = args[1]
		} else if len(args) == 1 {
			manifestPath = env("BACKUP_MANIFEST")
		} else {
			return usageError()
		}
		if manifestPath == "" {
			return errors.New("manifest path argument or BACKUP_MANIFEST is required")
		}
		targetURL := env("RESTORE_DATABASE_URL")
		if targetURL == "" {
			return errors.New("RESTORE_DATABASE_URL is required")
		}
		targetName := env("RESTORE_DATABASE_NAME")
		if targetName == "" {
			return errors.New("RESTORE_DATABASE_NAME is required")
		}
		verified, err := backup.RestoreBackup(ctx, backup.RestoreOptions{
			ManifestPath:       manifestPath,
			TargetDatabaseURL:  targetURL,
			TargetDatabaseName: targetName,
		})
		if err != nil {
			return err
		}
		return printJSON(struct {
			BackupPath   string          `json:"backup_path"`
			ManifestPath string          `json:"manifest_path"`
			Target       string          `json:"target_database"`
			Restored     bool            `json:"restored"`
			Manifest     backup.Manifest `json:"manifest"`
		}{
			BackupPath:   verified.BackupPath,
			ManifestPath: verified.ManifestPath,
			Target:       targetName,
			Restored:     true,
			Manifest:     verified.Manifest,
		})

	default:
		return usageError()
	}
}

func usageError() error {
	return errors.New("usage: relay-backup backup | verify [manifest] | restore [manifest]")
}

func printJSON(value any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetEscapeHTML(false)
	return enc.Encode(value)
}
