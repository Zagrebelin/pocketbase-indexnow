package indexnow

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/pocketbase/pocketbase/core"
	"github.com/pocketbase/pocketbase/tools/types"
)

func TestFlushMarksRecordsAsSent(t *testing.T) {
	app := newTestApp(t)
	rs := newRecordingServer(t, http.StatusOK)
	in := newTestIndexNow(t, app, rs.server.URL, IndexNowConfig{})

	mustCreateOutboxRecord(t, app, "https://example.com/1", OutboxStatusPending)
	mustCreateOutboxRecord(t, app, "https://example.com/2", OutboxStatusPending)

	in.flush(app)

	if hits := rs.hits(); hits != 1 {
		t.Fatalf("expected 1 request, got %d", hits)
	}
	if body := rs.body(); body["host"] != "https://example.com" {
		t.Fatalf("unexpected host: %v", body["host"])
	}

	for _, record := range findOutboxRecords(t, app, "") {
		if status := record.GetInt("status"); status != http.StatusOK {
			t.Fatalf("record %s: status = %d, want %d", record.Id, status, http.StatusOK)
		}
	}
}

func TestFlushBatches(t *testing.T) {
	app := newTestApp(t)
	rs := newRecordingServer(t, http.StatusOK)
	in := newTestIndexNow(t, app, rs.server.URL, IndexNowConfig{BatchSize: 2})

	for i := 0; i < 3; i++ {
		mustCreateOutboxRecord(t, app, fmt.Sprintf("https://example.com/%d", i), OutboxStatusPending)
	}

	in.flush(app)

	if hits := rs.hits(); hits != 2 {
		t.Fatalf("expected 2 batch requests, got %d", hits)
	}
	if pending := findOutboxRecords(t, app, "status = 0"); len(pending) != 0 {
		t.Fatalf("expected no pending records left, got %d", len(pending))
	}
}

func TestFlushGroupsByHost(t *testing.T) {
	app := newTestApp(t)
	rs := newRecordingServer(t, http.StatusOK)
	in := newTestIndexNow(t, app, rs.server.URL, IndexNowConfig{})

	// three hosts in a single chunk must go out as separate requests,
	// each with its own host field
	mustCreateOutboxRecord(t, app, "https://a.example.com/1", OutboxStatusPending)
	mustCreateOutboxRecord(t, app, "https://a.example.com/2", OutboxStatusPending)
	mustCreateOutboxRecord(t, app, "https://b.example.org/3", OutboxStatusPending)
	mustCreateOutboxRecord(t, app, "https://c.example.net/4", OutboxStatusPending)

	in.flush(app)

	if hits := rs.hits(); hits != 3 {
		t.Fatalf("expected 3 requests, got %d", hits)
	}

	hosts := map[string]bool{}
	for _, body := range rs.allBodies() {
		hosts[body["host"].(string)] = true
		urlList := body["urlList"].([]any)
		for _, u := range urlList {
			if !strings.HasPrefix(u.(string), body["host"].(string)) {
				t.Fatalf("url %v does not belong to host %v", u, body["host"])
			}
		}
	}
	if len(hosts) != 3 {
		t.Fatalf("expected 3 distinct hosts, got %d: %v", len(hosts), hosts)
	}

	for _, record := range findOutboxRecords(t, app, "") {
		if status := record.GetInt("status"); status != http.StatusOK {
			t.Fatalf("record %s: status = %d, want %d", record.Id, status, http.StatusOK)
		}
	}
}

func TestFlushSendsUrlsInCreatedOrder(t *testing.T) {
	app := newTestApp(t)
	rs := newRecordingServer(t, http.StatusOK)
	in := newTestIndexNow(t, app, rs.server.URL, IndexNowConfig{})

	first := mustCreateOutboxRecord(t, app, "https://example.com/first", OutboxStatusPending)
	second := mustCreateOutboxRecord(t, app, "https://example.com/second", OutboxStatusPending)
	third := mustCreateOutboxRecord(t, app, "https://example.com/third", OutboxStatusPending)

	now := types.NowDateTime()
	setCreated(t, app, first.Id, now.Add(-3*time.Second))
	setCreated(t, app, second.Id, now.Add(-2*time.Second))
	setCreated(t, app, third.Id, now.Add(-1*time.Second))

	in.flush(app)

	urlList, ok := rs.body()["urlList"].([]any)
	if !ok || len(urlList) != 3 {
		t.Fatalf("unexpected urlList: %v", rs.body()["urlList"])
	}
	want := []string{
		"https://example.com/first",
		"https://example.com/second",
		"https://example.com/third",
	}
	for i, url := range want {
		if urlList[i] != url {
			t.Fatalf("urlList[%d] = %v, want %q", i, urlList[i], url)
		}
	}
}

func TestFlushOn429EngagesThrottlingGate(t *testing.T) {
	app := newTestApp(t)
	rs := newRecordingServer(t, http.StatusTooManyRequests)
	in := newTestIndexNow(t, app, rs.server.URL, IndexNowConfig{ThrottlingDelay: 2 * time.Second})

	mustCreateOutboxRecord(t, app, "https://example.com/1", OutboxStatusPending)
	mustCreateOutboxRecord(t, app, "https://example.com/2", OutboxStatusPending)

	in.flush(app)

	if hits := rs.hits(); hits != 1 {
		t.Fatalf("expected 1 request, got %d", hits)
	}
	for _, record := range findOutboxRecords(t, app, "") {
		if status := record.GetInt("status"); status != http.StatusTooManyRequests {
			t.Fatalf("record %s: status = %d, want %d", record.Id, status, http.StatusTooManyRequests)
		}
	}

	in.mu.Lock()
	gated := in.nextAllowedAt.After(time.Now())
	in.mu.Unlock()
	if !gated {
		t.Fatal("expected the throttling gate to be engaged")
	}
}

func TestFlushMarksRecordsAsFailedOnTransportError(t *testing.T) {
	app := newTestApp(t)
	in := newTestIndexNow(t, app, "http://127.0.0.1:1", IndexNowConfig{})
	in.httpClient = &http.Client{Transport: failingTransport{}}

	mustCreateOutboxRecord(t, app, "https://example.com/1", OutboxStatusPending)

	in.flush(app)

	if failed := findOutboxRecords(t, app, "status < 0"); len(failed) != 1 {
		t.Fatalf("expected the record to be marked as failed, got %d", len(failed))
	}
}

func TestRetryFailed(t *testing.T) {
	app := newTestApp(t)
	rs := newRecordingServer(t, http.StatusOK)

	maxRetryAge := 24 * time.Hour
	in := newTestIndexNow(t, app, rs.server.URL, IndexNowConfig{MaxRetryAge: maxRetryAge})

	// retriable: transport errors, 429 and 5xx
	for i, status := range []OutboxStatus{OutboxStatusError, OutboxStatus(429), OutboxStatus(500)} {
		mustCreateOutboxRecord(t, app, fmt.Sprintf("https://example.com/retry/%d", i), status)
	}
	// never retried: pending, successful and permanent client errors
	for i, status := range []OutboxStatus{OutboxStatusPending, OutboxStatus(200), OutboxStatus(400), OutboxStatus(422)} {
		mustCreateOutboxRecord(t, app, fmt.Sprintf("https://example.com/keep/%d", i), status)
	}
	// retriable but outside of the retry window
	expired := mustCreateOutboxRecord(t, app, "https://example.com/expired", OutboxStatusError)
	setCreated(t, app, expired.Id, types.NowDateTime().Add(-maxRetryAge-time.Minute))

	in.retryFailed(app)

	if hits := rs.hits(); hits != 1 {
		t.Fatalf("expected 1 retry request, got %d", hits)
	}

	// only the retriable records must have been sent
	urlList, ok := rs.body()["urlList"].([]any)
	if !ok || len(urlList) != 3 {
		t.Fatalf("unexpected retry urlList: %v", rs.body()["urlList"])
	}

	// retried records are marked as sent
	if sent := findOutboxRecords(t, app, "status = 200"); len(sent) != 4 {
		t.Fatalf("expected 4 records with status 200, got %d", len(sent))
	}

	// permanent client errors are never retried
	if kept := findOutboxRecords(t, app, "status = 400"); len(kept) != 1 {
		t.Fatalf("expected the 400 record to be untouched, got %d", len(kept))
	}
	if kept := findOutboxRecords(t, app, "status = 422"); len(kept) != 1 {
		t.Fatalf("expected the 422 record to be untouched, got %d", len(kept))
	}

	// records outside the retry window are skipped
	if stale := findOutboxRecords(t, app, "status < 0"); len(stale) != 1 {
		t.Fatalf("expected the expired record to be untouched, got %d", len(stale))
	}
}

func TestRetryFailedWithoutCandidates(t *testing.T) {
	app := newTestApp(t)
	rs := newRecordingServer(t, http.StatusOK)
	in := newTestIndexNow(t, app, rs.server.URL, IndexNowConfig{})

	mustCreateOutboxRecord(t, app, "https://example.com/sent", OutboxStatus(200))

	in.retryFailed(app)

	if hits := rs.hits(); hits != 0 {
		t.Fatalf("expected no requests, got %d", hits)
	}
}

func TestOnServeFlushesLeftoverPending(t *testing.T) {
	app := newTestApp(t)
	rs := newRecordingServer(t, http.StatusOK)
	stopFlushTimer(t)

	InitWithConfig(app, IndexNowConfig{
		ApiKey:     "secret",
		Endpoint:   rs.server.URL,
		FlushDelay: time.Hour, // never fires within the test
	})

	if ok := createOutboxTable(app, defaultCollectionName); !ok {
		t.Fatal("failed to create the outbox collection")
	}

	pending := mustCreateOutboxRecord(t, app, "https://example.com/leftover", OutboxStatusPending)
	mustCreateOutboxRecord(t, app, "https://example.com/sent", OutboxStatus(http.StatusOK))

	// the ServeEvent carries the Router, so trigger with a router
	if err := app.OnServe().Trigger(&core.ServeEvent{App: app, Router: nil}); err != nil {
		t.Fatalf("failed to trigger OnServe: %v", err)
	}

	waitFor(t, time.Second, func() bool { return rs.hits() == 1 })

	byID := map[string]*core.Record{}
	for _, record := range findOutboxRecords(t, app, "") {
		byID[record.Id] = record
	}
	if got := byID[pending.Id].GetInt("status"); got != http.StatusOK {
		t.Fatalf("leftover pending record status = %d, want %d", got, http.StatusOK)
	}

	urlList, ok := rs.body()["urlList"].([]any)
	if !ok || len(urlList) != 1 || urlList[0] != "https://example.com/leftover" {
		t.Fatalf("unexpected flush urlList: %v", rs.body()["urlList"])
	}
}

// waitFor polls cond until it returns true or the timeout expires.
func waitFor(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("condition not met within timeout")
}

func TestCleanup(t *testing.T) {
	app := newTestApp(t)
	in := newTestIndexNow(t, app, "", IndexNowConfig{MaxRecordAge: 24 * time.Hour})

	mustCreateOutboxRecord(t, app, "https://example.com/fresh", OutboxStatus(200))
	expired := mustCreateOutboxRecord(t, app, "https://example.com/expired", OutboxStatus(429))
	setCreated(t, app, expired.Id, types.NowDateTime().Add(-25*time.Hour))

	in.cleanup(app)

	records := findOutboxRecords(t, app, "")
	if len(records) != 1 || records[0].GetString("url") != "https://example.com/fresh" {
		t.Fatalf("expected only the fresh record to survive, got %d records", len(records))
	}
}
