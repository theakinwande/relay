package http

import (
	"os"
	"strings"
	"testing"
)

// TestOpenAPIContract checks the hand-maintained spec stays in sync with the
// registered routes and public types. It intentionally avoids a YAML
// dependency: it asserts the spec parses as YAML in CI via python and that
// every path/schema/security scheme the API exposes is documented.
func TestOpenAPIContract(t *testing.T) {
	data, err := os.ReadFile("../../docs/openapi.yaml")
	if err != nil {
		t.Fatalf("read openapi spec: %v", err)
	}
	spec := string(data)

	requiredPaths := []string{
		"/healthz:", "/readyz:",
		"/v1/jobs:", "/v1/jobs/{id}:", "/v1/jobs/{id}/cancel:", "/v1/jobs/{id}/attempts:",
		"/v1/queues/{name}:",
		"/v1/auth/api-keys:", "/v1/auth/api-keys/{id}/revoke:", "/v1/auth/api-keys/{id}/rotate:",
		"/v1/admin/projects:", "/v1/admin/projects/{id}/api-keys:",
	}
	for _, path := range requiredPaths {
		if !strings.Contains(spec, path) {
			t.Errorf("openapi spec missing path %q", path)
		}
	}
	requiredTokens := []string{
		"openapi: 3.1.0",
		"bearerAuth:",
		"scheme: bearer",
		"JobStatus:",
		"pending, scheduled, processing, completed, failed, dead, canceled",
		"SubmitJobRequest:", "Job:", "Attempt:", "QueueConfig:", "QueueConfigUpdate:",
		"Project:", "APIKey:", "CreatedAPIKey:", "CreateAPIKeyRequest:",
		"ListJobsResponse:", "ListAttemptsResponse:", "ListAPIKeysResponse:",
		"Error:",
		"IdempotencyConflict",
		"api_key:",
	}
	for _, token := range requiredTokens {
		if !strings.Contains(spec, token) {
			t.Errorf("openapi spec missing %q", token)
		}
	}
	// The spec must never contain a stored hash field.
	if strings.Contains(spec, "key_hash") {
		t.Error("openapi spec exposes key_hash")
	}
}
