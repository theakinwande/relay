package http

import (
	"net/http"
	"os"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/go-chi/chi/v5"
	"go.yaml.in/yaml/v3"

	"github.com/theakinwande/relay/internal/auth"
	"github.com/theakinwande/relay/internal/jobs"
	relayschedule "github.com/theakinwande/relay/internal/schedule"
)

// TestOpenAPIContract parses docs/openapi.yaml as YAML and checks the
// hand-maintained spec against the registered chi routes and public JSON
// shapes. It intentionally has no build-time code generation, but a broken
// spec (invalid YAML, dangling $ref, missing/extra route or method, stale
// schema field) fails the test.
func TestOpenAPIContract(t *testing.T) {
	data, err := os.ReadFile("../../docs/openapi.yaml")
	if err != nil {
		t.Fatalf("read openapi spec: %v", err)
	}
	var doc map[string]any
	if err := yaml.Unmarshal(data, &doc); err != nil {
		t.Fatalf("openapi.yaml is not valid YAML: %v", err)
	}
	if got, _ := doc["openapi"].(string); got != "3.1.0" {
		t.Fatalf("openapi version = %q, want 3.1.0", got)
	}

	// OpenAPI 3.1 removed the 3.0 `nullable` keyword; nullability must be a
	// type union such as `type: [string, "null"]`.
	walkAny(doc, func(path string, v any) {
		if m, ok := v.(map[string]any); ok {
			if _, ok := m["nullable"]; ok {
				t.Errorf("%s: nullable is not valid in OpenAPI 3.1", path)
			}
		}
	})

	// Every required property must be declared in the same schema object.
	walkAny(doc, func(path string, v any) {
		m, ok := v.(map[string]any)
		if !ok {
			return
		}
		rawRequired, ok := m["required"]
		if !ok {
			return
		}
		// Parameter and requestBody objects use a boolean `required`.
		if _, isBool := rawRequired.(bool); isBool {
			return
		}
		required, ok := rawRequired.([]any)
		if !ok {
			t.Errorf("%s.required is neither a boolean nor a list", path)
			return
		}
		props, _ := m["properties"].(map[string]any)
		for _, raw := range required {
			name, ok := raw.(string)
			if !ok {
				t.Errorf("%s.required contains a non-string entry", path)
				continue
			}
			if _, ok := props[name]; !ok {
				t.Errorf("%s.required references undeclared property %q", path, name)
			}
		}
	})

	// Every $ref must resolve inside the document.
	walkAny(doc, func(path string, v any) {
		if m, ok := v.(map[string]any); ok {
			if ref, ok := m["$ref"].(string); ok {
				if !resolveRef(doc, ref) {
					t.Errorf("%s: dangling $ref %q", path, ref)
				}
			}
		}
	})

	paths, ok := doc["paths"].(map[string]any)
	if !ok || len(paths) == 0 {
		t.Fatal("openapi.yaml has no paths map")
	}
	specRoutes := map[string]map[string]bool{}
	for path, rawItem := range paths {
		item, ok := rawItem.(map[string]any)
		if !ok {
			t.Errorf("path %s is not a mapping", path)
			continue
		}
		methods := map[string]bool{}
		for method, rawOp := range item {
			method = strings.ToUpper(method)
			if !isHTTPMethod(method) {
				continue
			}
			methods[method] = true
			op, ok := rawOp.(map[string]any)
			if !ok {
				t.Errorf("%s %s operation is not a mapping", method, path)
				continue
			}
			responses, ok := op["responses"].(map[string]any)
			if !ok || len(responses) == 0 {
				t.Errorf("%s %s has no documented responses", method, path)
			}
			for code, rawResp := range responses {
				resp := derefMap(t, doc, rawResp)
				if m, ok := resp.(map[string]any); ok {
					if ref, ok := m["$ref"].(string); ok {
						t.Errorf("%s %s response %s unresolved ref %q", method, path, code, ref)
					}
				}
			}
		}
		specRoutes[path] = methods
	}

	// Registered chi routes must match the documented paths and methods.
	srv := NewServer(newTestLogger(), fakeReadiness{}, fakeJobStore{})
	actualRoutes := map[string]map[string]bool{}
	if err := chi.Walk(srv.router, func(method, route string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		if actualRoutes[route] == nil {
			actualRoutes[route] = map[string]bool{}
		}
		actualRoutes[route][method] = true
		return nil
	}); err != nil {
		t.Fatalf("walk routes: %v", err)
	}
	for path, methods := range actualRoutes {
		documented, ok := specRoutes[path]
		if !ok {
			t.Errorf("registered route %s missing from openapi paths", path)
			continue
		}
		for method := range methods {
			if !documented[method] {
				t.Errorf("registered route %s %s missing from openapi", method, path)
			}
		}
	}
	for path, methods := range specRoutes {
		registered, ok := actualRoutes[path]
		if !ok {
			t.Errorf("openapi path %s is not registered on the router", path)
			continue
		}
		for method := range methods {
			if !registered[method] {
				t.Errorf("openapi operation %s %s is not registered", method, path)
			}
		}
	}

	components, ok := doc["components"].(map[string]any)
	if !ok {
		t.Fatal("openapi.yaml has no components")
	}
	schemas, ok := components["schemas"].(map[string]any)
	if !ok {
		t.Fatal("openapi.yaml has no components.schemas")
	}
	requiredSchemas := []string{
		"JobStatus", "SubmitJobRequest", "Job", "Attempt", "QueueConfig", "QueueConfigUpdate",
		"Schedule", "CreateScheduleRequest", "UpdateScheduleRequest", "ListSchedulesResponse",
		"Project", "APIKey", "CreatedAPIKey", "CreateAPIKeyRequest",
		"ListJobsResponse", "ListAttemptsResponse", "ListAPIKeysResponse", "Error",
	}
	for _, name := range requiredSchemas {
		if _, ok := schemas[name]; !ok {
			t.Errorf("openapi schema %s is missing", name)
		}
	}

	// Schema fields must cover the JSON tags of the Go API types.
	assertSchemaPropertiesMatch(t, schemas, "Schedule", relayschedule.Schedule{})
	assertSchemaPropertiesMatch(t, schemas, "CreateScheduleRequest", scheduleCreateRequest{})
	assertSchemaPropertiesMatch(t, schemas, "UpdateScheduleRequest", scheduleUpdateRequest{})
	assertSchemaPropertiesMatch(t, schemas, "SubmitJobRequest", jobs.CreateRequest{})
	assertSchemaPropertiesMatch(t, schemas, "Job", jobs.Job{})
	assertSchemaPropertiesMatch(t, schemas, "Attempt", jobs.Attempt{})
	assertSchemaPropertiesMatch(t, schemas, "QueueConfig", queueConfigResponse{})
	assertSchemaPropertiesMatch(t, schemas, "QueueConfigUpdate", queueConfigRequest{})
	assertSchemaPropertiesMatch(t, schemas, "Project", auth.Project{})
	assertSchemaPropertiesMatch(t, schemas, "APIKey", auth.APIKey{})
	assertSchemaPropertiesMatch(t, schemas, "CreateAPIKeyRequest", createAPIKeyRequest{})

	statusSchema := mapAt(t, schemas, "JobStatus")
	enum := strings.Join(stringSlice(t, statusSchema["enum"]), ", ")
	if enum != "pending, scheduled, processing, completed, failed, dead, canceled" {
		t.Errorf("JobStatus enum = %q", enum)
	}

	errorSchema := mapAt(t, schemas, "Error")
	errorProps := mapAt(t, errorSchema, "properties")
	codeProp := mapAt(t, errorProps, "code")
	codes := stringSlice(t, codeProp["enum"])
	if !contains(codes, "rate_limited") || !contains(codes, "quota_exceeded") {
		t.Errorf("Error.code enum = %v, want rate_limited and quota_exceeded", codes)
	}

	responses := mapAt(t, components, "responses")
	tmr := mapAt(t, responses, "TooManyRequests")
	if desc, _ := tmr["description"].(string); !strings.Contains(desc, "quota_exceeded") || !strings.Contains(desc, "rate_limited") {
		t.Errorf("TooManyRequests description does not cover rate_limited and quota_exceeded: %q", desc)
	}
	if _, stale := responses["RateLimited"]; stale {
		t.Error("stale RateLimited response component still present")
	}
	if _, stale := responses["QuotaExceeded"]; stale {
		t.Error("stale QuotaExceeded response component still present")
	}

	postSchedule := mapAt(t, mapAt(t, paths, "/v1/schedules"), "post")
	postScheduleResponses := mapAt(t, postSchedule, "responses")
	if _, ok := postScheduleResponses["429"]; !ok {
		t.Error("POST /v1/schedules must document 429 (rate limit or quota exceeded)")
	}

	// Security schemes and no leaked secret hash fields.
	securitySchemes := mapAt(t, components, "securitySchemes")
	bearer := mapAt(t, securitySchemes, "bearerAuth")
	if bearer["type"] != "http" || bearer["scheme"] != "bearer" {
		t.Errorf("bearerAuth = %+v", bearer)
	}
	if strings.Contains(string(data), "key_hash") {
		t.Error("openapi spec exposes key_hash")
	}
}

func isHTTPMethod(m string) bool {
	switch m {
	case "GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS", "TRACE":
		return true
	default:
		return false
	}
}

func walkAny(v any, fn func(path string, v any)) {
	var walk func(path string, v any)
	walk = func(path string, v any) {
		fn(path, v)
		switch node := v.(type) {
		case map[string]any:
			keys := make([]string, 0, len(node))
			for k := range node {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				walk(path+"."+k, node[k])
			}
		case []any:
			for _, item := range node {
				walk(path+"[]", item)
			}
		}
	}
	walk("$", v)
}

func resolveRef(doc map[string]any, ref string) bool {
	if !strings.HasPrefix(ref, "#/") {
		return false
	}
	var cur any = doc
	for _, part := range strings.Split(strings.TrimPrefix(ref, "#/"), "/") {
		part = strings.ReplaceAll(strings.ReplaceAll(part, "~1", "/"), "~0", "~")
		m, ok := cur.(map[string]any)
		if !ok {
			return false
		}
		cur, ok = m[part]
		if !ok {
			return false
		}
	}
	return true
}

func derefMap(t *testing.T, doc map[string]any, v any) any {
	t.Helper()
	m, ok := v.(map[string]any)
	if !ok {
		return v
	}
	ref, ok := m["$ref"].(string)
	if !ok {
		return v
	}
	if !strings.HasPrefix(ref, "#/") {
		return nil
	}
	var cur any = doc
	for _, part := range strings.Split(strings.TrimPrefix(ref, "#/"), "/") {
		next, ok := cur.(map[string]any)
		if !ok {
			return nil
		}
		cur, ok = next[part]
		if !ok {
			return nil
		}
	}
	return cur
}

func mapAt(t *testing.T, m map[string]any, key string) map[string]any {
	t.Helper()
	child, ok := m[key].(map[string]any)
	if !ok {
		t.Fatalf("missing mapping %q", key)
	}
	return child
}

func stringSlice(t *testing.T, v any) []string {
	t.Helper()
	items, ok := v.([]any)
	if !ok {
		t.Fatalf("value %v is not a list", v)
	}
	out := make([]string, 0, len(items))
	for _, item := range items {
		s, ok := item.(string)
		if !ok {
			t.Fatalf("list item %v is not a string", item)
		}
		out = append(out, s)
	}
	return out
}

func contains(items []string, want string) bool {
	for _, item := range items {
		if item == want {
			return true
		}
	}
	return false
}

func assertSchemaPropertiesMatch(t *testing.T, schemas map[string]any, name string, sample any) {
	t.Helper()
	schema := mapAt(t, schemas, name)
	props := mapAt(t, schema, "properties")
	typ := reflect.TypeOf(sample)
	expected := map[string]bool{}
	for i := 0; i < typ.NumField(); i++ {
		field := typ.Field(i)
		if !field.IsExported() {
			continue
		}
		tag := field.Tag.Get("json")
		if tag == "-" {
			continue
		}
		jsonName := strings.Split(tag, ",")[0]
		if jsonName == "" {
			jsonName = field.Name
		}
		expected[jsonName] = true
		if _, ok := props[jsonName]; !ok {
			t.Errorf("schema %s missing property %q for Go field %s", name, jsonName, field.Name)
		}
	}
	for prop := range props {
		if !expected[prop] {
			t.Errorf("schema %s has property %q not present on Go type %s", name, prop, typ.Name())
		}
	}
}
