package auth

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	keyPrefix        = "rl_live_"
	keyRandomBytes   = 32
	displayPrefixLen = 16
	MaxNameLen       = 100
)

var (
	ErrInvalidKey    = errors.New("invalid api key")
	ErrQuotaExceeded = errors.New("project quota exceeded")
	ErrNotFound      = errors.New("not found")
	ErrProjectExists = errors.New("project already exists")
	ErrInvalidInput  = errors.New("invalid auth input")
)

type Project struct {
	ID        string    `json:"id"`
	Name      string    `json:"name"`
	CreatedAt time.Time `json:"created_at"`
}

// APIKey is the stored metadata for a key. It never contains plaintext or
// hash material suitable for authentication.
type APIKey struct {
	ID         string     `json:"id"`
	ProjectID  string     `json:"project_id"`
	Name       string     `json:"name"`
	Prefix     string     `json:"prefix"`
	RevokedAt  *time.Time `json:"revoked_at,omitempty"`
	ExpiresAt  *time.Time `json:"expires_at,omitempty"`
	LastUsedAt *time.Time `json:"last_used_at,omitempty"`
	CreatedAt  time.Time  `json:"created_at"`
}

// CreatedKey carries the plaintext secret exactly once, at creation/rotation.
type CreatedKey struct {
	APIKey    APIKey
	Plaintext string
}

// Principal is the authenticated caller resolved from a valid API key.
type Principal struct {
	ProjectID string
	APIKeyID  string
}

// GenerateKey creates a new plaintext key, its display prefix, and its hash.
func GenerateKey() (plaintext, prefix, hash string, err error) {
	buf := make([]byte, keyRandomBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", "", "", fmt.Errorf("generate api key: %w", err)
	}
	plaintext = keyPrefix + base64.RawURLEncoding.EncodeToString(buf)
	if len(plaintext) > displayPrefixLen {
		prefix = plaintext[:displayPrefixLen]
	} else {
		prefix = plaintext
	}
	return plaintext, prefix, HashKey(plaintext), nil
}

// HashKey returns the SHA-256 hex digest stored for a plaintext key.
// Keys are high-entropy random values, so a fast hash at rest is safe.
func HashKey(plaintext string) string {
	sum := sha256.Sum256([]byte(plaintext))
	return hex.EncodeToString(sum[:])
}

func NormalizeProjectName(raw string) (string, error) {
	name := strings.TrimSpace(raw)
	if name == "" || len([]rune(name)) > MaxNameLen || strings.ContainsAny(name, "\x00\n\r\t") {
		return "", fmt.Errorf("%w: project name must be between 1 and %d characters", ErrInvalidInput, MaxNameLen)
	}
	return name, nil
}

func NormalizeKeyName(raw string) (string, error) {
	name := strings.TrimSpace(raw)
	if len([]rune(name)) > MaxNameLen || strings.ContainsAny(name, "\x00\n\r\t") {
		return "", fmt.Errorf("%w: api key name must be at most %d characters", ErrInvalidInput, MaxNameLen)
	}
	return name, nil
}
