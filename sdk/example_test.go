package relayclient_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"

	"github.com/theakinwande/relay/sdk"
)

func ExampleClient_SubmitJob() {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"00000000-0000-4000-8000-000000000001","queue":"emails","task_name":"send_welcome","payload":{"email":"dev@example.com"},"status":"pending","priority":0,"attempts":0,"max_attempts":3,"created_at":"2026-12-20T10:00:00Z","updated_at":"2026-12-20T10:00:00Z"}`))
	}))
	defer srv.Close()

	client, err := relayclient.NewClient(relayclient.Config{
		BaseURL: srv.URL,
		APIKey:  "rl_live_example", // in real code: os.Getenv("RELAY_API_KEY")
	})
	if err != nil {
		// In a real application, handle the error.
		panic(err)
	}
	_ = client

	job, _, err := client.SubmitJob(context.Background(), relayclient.SubmitJobRequest{
		Queue:          "emails",
		TaskName:       "send_welcome",
		Payload:        json.RawMessage(`{"email":"dev@example.com"}`),
		IdempotencyKey: "welcome-123",
	})
	if err != nil {
		panic(err)
	}
	fmt.Println(job.Status)
	// Output: pending
}
