package auth

import (
	"strings"
	"testing"
)

func TestGenerateKey(t *testing.T) {
	p1, prefix1, hash1, err := GenerateKey()
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	if !strings.HasPrefix(p1, "rl_live_") {
		t.Fatalf("plaintext %q missing rl_live_ prefix", p1)
	}
	if len(p1) < 40 {
		t.Fatalf("plaintext too short: %d chars", len(p1))
	}
	if prefix1 == "" || !strings.HasPrefix(p1, prefix1) || len(prefix1) > 32 {
		t.Fatalf("prefix = %q", prefix1)
	}
	if hash1 != HashKey(p1) {
		t.Fatalf("hash mismatch")
	}
	if strings.Contains(hash1, p1) {
		t.Fatal("hash contains plaintext")
	}
	p2, _, _, err := GenerateKey()
	if err != nil {
		t.Fatalf("GenerateKey 2: %v", err)
	}
	if p1 == p2 {
		t.Fatal("generated keys must be unique")
	}
}

func TestHashKeyDeterministic(t *testing.T) {
	if HashKey("abc") != HashKey("abc") || HashKey("abc") == HashKey("abd") {
		t.Fatal("HashKey must be deterministic and input-sensitive")
	}
	if len(HashKey("abc")) != 64 {
		t.Fatalf("sha256 hex length = %d, want 64", len(HashKey("abc")))
	}
}

func TestNormalizeNames(t *testing.T) {
	if _, err := NormalizeProjectName("  proj  "); err != nil {
		t.Fatalf("valid project name: %v", err)
	}
	if _, err := NormalizeProjectName("   "); err == nil {
		t.Fatal("expected empty project name error")
	}
	if _, err := NormalizeProjectName(strings.Repeat("x", MaxNameLen+1)); err == nil {
		t.Fatal("expected long project name error")
	}
	if _, err := NormalizeKeyName(""); err != nil {
		t.Fatalf("empty key name should be allowed: %v", err)
	}
}
