package auth

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

type Repository struct {
	pool       *pgxpool.Pool
	maxAPIKeys int // global default quota; 0 = unlimited
}

func NewRepository(pool *pgxpool.Pool) *Repository {
	return &Repository{pool: pool}
}

// NewRepositoryWithQuotas sets the global default API-key quota. A
// per-project max_api_keys column overrides it.
func NewRepositoryWithQuotas(pool *pgxpool.Pool, maxAPIKeys int) *Repository {
	return &Repository{pool: pool, maxAPIKeys: maxAPIKeys}
}

// lockProject locks the project row and returns the effective API-key quota.
func (r *Repository) lockProject(ctx context.Context, tx pgx.Tx, projectID string) (int, error) {
	var pMax pgtype.Int4
	err := tx.QueryRow(ctx, `SELECT max_api_keys FROM projects WHERE id = $1 FOR UPDATE`, projectID).Scan(&pMax)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return 0, ErrNotFound
		}
		return 0, fmt.Errorf("lock project: %w", err)
	}
	if pMax.Valid {
		return int(pMax.Int32), nil
	}
	return r.maxAPIKeys, nil
}

const apiKeyColumns = `id, project_id, name, prefix, revoked_at, expires_at, last_used_at, created_at`

func scanAPIKey(row pgx.Row) (APIKey, error) {
	var key APIKey
	var revokedAt, expiresAt, lastUsedAt *time.Time
	// pgx scans NULL timestamps into *time.Time as nil.
	if err := row.Scan(&key.ID, &key.ProjectID, &key.Name, &key.Prefix, &revokedAt, &expiresAt, &lastUsedAt, &key.CreatedAt); err != nil {
		return APIKey{}, err
	}
	key.RevokedAt, key.ExpiresAt, key.LastUsedAt = revokedAt, expiresAt, lastUsedAt
	key.CreatedAt = key.CreatedAt.UTC()
	return key, nil
}

func (r *Repository) CreateProject(ctx context.Context, name string) (Project, error) {
	normalized, err := NormalizeProjectName(name)
	if err != nil {
		return Project{}, err
	}
	var project Project
	err = r.pool.QueryRow(ctx, `
		INSERT INTO projects (name) VALUES ($1) RETURNING id, name, created_at
	`, normalized).Scan(&project.ID, &project.Name, &project.CreatedAt)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" {
			return Project{}, ErrProjectExists
		}
		return Project{}, fmt.Errorf("create project: %w", err)
	}
	project.CreatedAt = project.CreatedAt.UTC()
	return project, nil
}

func (r *Repository) GetProject(ctx context.Context, id string) (Project, error) {
	var project Project
	err := r.pool.QueryRow(ctx, `SELECT id, name, created_at FROM projects WHERE id = $1`, id).Scan(&project.ID, &project.Name, &project.CreatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Project{}, ErrNotFound
		}
		return Project{}, fmt.Errorf("query project: %w", err)
	}
	project.CreatedAt = project.CreatedAt.UTC()
	return project, nil
}

func (r *Repository) CreateAPIKey(ctx context.Context, projectID, name string, expiresAt *time.Time) (CreatedKey, error) {
	normalized, err := NormalizeKeyName(name)
	if err != nil {
		return CreatedKey{}, err
	}
	plaintext, prefix, hash, err := GenerateKey()
	if err != nil {
		return CreatedKey{}, err
	}

	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return CreatedKey{}, fmt.Errorf("begin transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	maxKeys, err := r.lockProject(ctx, tx, projectID)
	if err != nil {
		return CreatedKey{}, err
	}
	if maxKeys > 0 {
		var count int
		if err := tx.QueryRow(ctx, `
			SELECT COUNT(*) FROM api_keys WHERE project_id = $1 AND revoked_at IS NULL
		`, projectID).Scan(&count); err != nil {
			return CreatedKey{}, fmt.Errorf("count api keys: %w", err)
		}
		if count >= maxKeys {
			return CreatedKey{}, fmt.Errorf("%w: maximum api keys (%d) reached", ErrQuotaExceeded, maxKeys)
		}
	}

	key, err := scanAPIKey(tx.QueryRow(ctx, `
		INSERT INTO api_keys (project_id, name, prefix, key_hash, expires_at)
		VALUES ($1, $2, $3, $4, $5)
		RETURNING `+apiKeyColumns, projectID, normalized, prefix, hash, expiresAt))
	if err != nil {
		return CreatedKey{}, fmt.Errorf("create api key: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return CreatedKey{}, fmt.Errorf("commit transaction: %w", err)
	}
	return CreatedKey{APIKey: key, Plaintext: plaintext}, nil
}

func (r *Repository) ListAPIKeys(ctx context.Context, projectID string) ([]APIKey, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT `+apiKeyColumns+` FROM api_keys WHERE project_id = $1 ORDER BY created_at DESC, id DESC
	`, projectID)
	if err != nil {
		return nil, fmt.Errorf("list api keys: %w", err)
	}
	defer rows.Close()
	keys := make([]APIKey, 0)
	for rows.Next() {
		key, err := scanAPIKey(rows)
		if err != nil {
			return nil, fmt.Errorf("scan api key: %w", err)
		}
		keys = append(keys, key)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterate api keys: %w", err)
	}
	return keys, nil
}

func (r *Repository) RevokeAPIKey(ctx context.Context, projectID, keyID string) error {
	tag, err := r.pool.Exec(ctx, `
		UPDATE api_keys SET revoked_at = COALESCE(revoked_at, NOW())
		WHERE id = $1 AND project_id = $2
	`, keyID, projectID)
	if err != nil {
		return fmt.Errorf("revoke api key: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}
	return nil
}

// RotateAPIKey atomically issues a replacement key and revokes the old one.
// If any step fails the transaction rolls back, leaving the old key valid.
func (r *Repository) RotateAPIKey(ctx context.Context, projectID, keyID string, expiresAt *time.Time) (CreatedKey, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return CreatedKey{}, fmt.Errorf("begin rotation transaction: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var name string
	var revokedAt *time.Time
	err = tx.QueryRow(ctx, `
		SELECT name, revoked_at FROM api_keys WHERE id = $1 AND project_id = $2 FOR UPDATE
	`, keyID, projectID).Scan(&name, &revokedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return CreatedKey{}, ErrNotFound
		}
		return CreatedKey{}, fmt.Errorf("lock api key for rotation: %w", err)
	}
	if revokedAt != nil {
		return CreatedKey{}, ErrInvalidKey
	}

	// Rotation is net-zero for quota: count excluding the key being
	// replaced so it remains possible at the quota boundary.
	maxKeys, err := r.lockProject(ctx, tx, projectID)
	if err != nil {
		return CreatedKey{}, err
	}
	if maxKeys > 0 {
		var count int
		if err := tx.QueryRow(ctx, `
			SELECT COUNT(*) FROM api_keys WHERE project_id = $1 AND revoked_at IS NULL AND id <> $2
		`, projectID, keyID).Scan(&count); err != nil {
			return CreatedKey{}, fmt.Errorf("count api keys: %w", err)
		}
		if count >= maxKeys {
			return CreatedKey{}, fmt.Errorf("%w: maximum api keys (%d) reached", ErrQuotaExceeded, maxKeys)
		}
	}

	plaintext, prefix, hash, err := GenerateKey()
	if err != nil {
		return CreatedKey{}, err
	}
	key, err := scanAPIKey(tx.QueryRow(ctx, `
		INSERT INTO api_keys (project_id, name, prefix, key_hash, expires_at)
		VALUES ($1, $2, $3, $4, $5)
		RETURNING `+apiKeyColumns, projectID, name, prefix, hash, expiresAt))
	if err != nil {
		return CreatedKey{}, fmt.Errorf("create replacement api key: %w", err)
	}
	if _, err := tx.Exec(ctx, `UPDATE api_keys SET revoked_at = NOW() WHERE id = $1`, keyID); err != nil {
		return CreatedKey{}, fmt.Errorf("revoke rotated api key: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return CreatedKey{}, fmt.Errorf("commit rotation transaction: %w", err)
	}
	return CreatedKey{APIKey: key, Plaintext: plaintext}, nil
}

// Verify resolves a plaintext API key to its principal. Invalid, revoked,
// and expired keys are indistinguishable to callers.
func (r *Repository) Verify(ctx context.Context, plaintext string) (Principal, error) {
	if plaintext == "" {
		return Principal{}, ErrInvalidKey
	}
	var principal Principal
	var expiresAt *time.Time
	err := r.pool.QueryRow(ctx, `
		SELECT id, project_id, expires_at FROM api_keys
		WHERE key_hash = $1 AND revoked_at IS NULL
	`, HashKey(plaintext)).Scan(&principal.APIKeyID, &principal.ProjectID, &expiresAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Principal{}, ErrInvalidKey
		}
		return Principal{}, fmt.Errorf("verify api key: %w", err)
	}
	if expiresAt != nil && !expiresAt.After(time.Now()) {
		return Principal{}, ErrInvalidKey
	}
	// Best-effort throttled last-used update; failure must not fail auth.
	_, _ = r.pool.Exec(ctx, `
		UPDATE api_keys SET last_used_at = NOW()
		WHERE id = $1 AND (last_used_at IS NULL OR last_used_at < NOW() - INTERVAL '5 minutes')
	`, principal.APIKeyID)
	return principal, nil
}
