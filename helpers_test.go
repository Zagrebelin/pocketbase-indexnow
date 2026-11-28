package indexnow

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/pocketbase/dbx"
	"github.com/pocketbase/pocketbase/core"
	"github.com/pocketbase/pocketbase/tests"
	"github.com/pocketbase/pocketbase/tools/types"
)

// newTestApp returns an isolated pocketbase test application backed
// by an empty temporary data directory.
func newTestApp(t *testing.T) *tests.TestApp {
	t.Helper()

	app, err := tests.NewTestApp(t.TempDir())
	if err != nil {
		t.Fatalf("failed to initialize test app: %v", err)
	}
	t.Cleanup(func() { app.Cleanup() })

	return app
}

// newTestIndexNow wires a test indexNow instance with the provided endpoint
// and (when app is set) ensures that the outbox collection exists.
func newTestIndexNow(t *testing.T, app core.App, endpoint string, config IndexNowConfig) *indexNow {
	t.Helper()

	config.CollectionName = defaultCollectionName
	config.Endpoint = endpoint
	if config.ApiKey == "" {
		config.ApiKey = "test-api-key"
	}
	if config.FlushDelay == 0 {
		// long enough to never fire within a test run
		config.FlushDelay = time.Hour
	}
	if config.BatchSize == 0 {
		config.BatchSize = defaultBatchSize
	}
	if config.ThrottlingDelay == 0 {
		config.ThrottlingDelay = defaultThrottlingDelay
	}
	if config.MaxRetryAge == 0 {
		config.MaxRetryAge = defaultMaxRetryAge
	}
	if config.MaxRecordAge == 0 {
		config.MaxRecordAge = defaultMaxRecordAge
	}

	logger := slog.New(slog.DiscardHandler)
	if app != nil {
		logger = app.Logger()
	}

	in := &instance
	in.app = app
	in.config = config
	in.logger = logger
	in.httpClient = &http.Client{Timeout: 10 * time.Second}

	if app != nil && !createOutboxTable(app, config.CollectionName) {
		t.Fatal("failed to create the outbox collection")
	}

	return in
}

// stopFlushTimer cancels any pending flush timer of the global instance
// on test cleanup.
func stopFlushTimer(t *testing.T) {
	t.Helper()
	t.Cleanup(func() {
		instance.mu.Lock()
		if instance.timer != nil {
			instance.timer.Stop()
			instance.timer = nil
		}
		instance.mu.Unlock()
	})
}

func mustCreateOutboxRecord(t *testing.T, app core.App, url string, status OutboxStatus) *core.Record {
	t.Helper()

	collection, err := app.FindCollectionByNameOrId(defaultCollectionName)
	if err != nil {
		t.Fatalf("failed to find the outbox collection: %v", err)
	}

	record := core.NewRecord(collection)
	record.Set("url", url)
	record.Set("status", int(status))
	if err := app.Save(record); err != nil {
		t.Fatalf("failed to save an outbox record: %v", err)
	}

	return record
}

// setCreated overrides the record "created" timestamp straight in the db,
// bypassing the autodate field logic.
func setCreated(t *testing.T, app core.App, id string, created types.DateTime) {
	t.Helper()

	_, err := app.DB().Update(
		defaultCollectionName,
		dbx.Params{"created": created},
		dbx.HashExp{"id": id},
	).Execute()
	if err != nil {
		t.Fatalf("failed to update the created timestamp: %v", err)
	}
}

func findOutboxRecords(t *testing.T, app core.App, filter string, params ...dbx.Params) []*core.Record {
	t.Helper()

	records, err := app.FindRecordsByFilter(defaultCollectionName, filter, "created", 0, 0, params...)
	if err != nil {
		t.Fatalf("failed to find outbox records: %v", err)
	}

	return records
}

// recordingServer is an httptest server stub emulating the IndexNow api.
type recordingServer struct {
	server *httptest.Server

	mu              sync.Mutex
	status          int
	requests        int
	bodies          []map[string]any
	lastBody        map[string]any
	lastContentType string
}

func newRecordingServer(t *testing.T, status int) *recordingServer {
	t.Helper()

	rs := &recordingServer{status: status}
	rs.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)

		body := map[string]any{}
		_ = json.Unmarshal(raw, &body)

		rs.mu.Lock()
		rs.requests++
		rs.bodies = append(rs.bodies, body)
		rs.lastBody = body
		rs.lastContentType = r.Header.Get("Content-Type")
		rs.mu.Unlock()

		w.WriteHeader(rs.status)
	}))
	t.Cleanup(rs.server.Close)

	return rs
}

func (rs *recordingServer) setStatus(status int) {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	rs.status = status
}

func (rs *recordingServer) hits() int {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	return rs.requests
}

func (rs *recordingServer) body() map[string]any {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	return rs.lastBody
}

func (rs *recordingServer) allBodies() []map[string]any {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	return append([]map[string]any{}, rs.bodies...)
}

func (rs *recordingServer) contentType() string {
	rs.mu.Lock()
	defer rs.mu.Unlock()
	return rs.lastContentType
}
