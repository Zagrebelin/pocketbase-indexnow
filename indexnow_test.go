package indexnow

import (
	"errors"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/pocketbase/pocketbase/core"
)

// failingTransport always fails with a transport error.
type failingTransport struct{}

func (failingTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errors.New("simulated transport error")
}

func TestHostOf(t *testing.T) {
	tests := []struct {
		name string
		url  string
		want string
	}{
		{"plain url", "https://example.com/page", "https://example.com"},
		{"url with query", "https://example.com/page?utm=1#top", "https://example.com"},
		{"url with port", "http://example.com:8080/page", "http://example.com:8080"},
		{"url with auth data", "http://foo:bar@example.com/page", "http://example.com"},
		{"url with auth data and port", "http://foo:bar@example.com:8000/page", "http://example.com:8000"},
		{"no host", "some-invalid-url", "some-invalid-url"},
		{"parse error", "http://[::1", "http://[::1"},
		{"empty", "", ""},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := hostOf(test.url); got != test.want {
				t.Fatalf("hostOf(%q) = %q, want %q", test.url, got, test.want)
			}
		})
	}
}

func TestGroupByHost(t *testing.T) {
	app := newTestApp(t)
	newTestIndexNow(t, app, "", IndexNowConfig{})

	recs := []*core.Record{}
	urls := []string{
		"https://a.example.com/1",
		"https://b.example.org/2",
		"https://a.example.com/3",
		"https://c.example.net/4",
	}
	for _, u := range urls {
		recs = append(recs, mustCreateOutboxRecord(t, app, u, OutboxStatusPending))
	}

	groups := groupByHost(recs)

	byHost := map[string][]string{
		"https://a.example.com": {"https://a.example.com/1", "https://a.example.com/3"},
		"https://b.example.org": {"https://b.example.org/2"},
		"https://c.example.net": {"https://c.example.net/4"},
	}
	if len(groups) != len(byHost) {
		t.Fatalf("group count = %d, want %d: %v", len(groups), len(byHost), groups)
	}
	for host, want := range byHost {
		gotRecords, ok := groups[host]
		if !ok {
			t.Fatalf("missing group for host %q: %v", host, groups)
		}
		if len(gotRecords) != len(want) {
			t.Fatalf("group %q = %d records, want %d: %v", host, len(gotRecords), len(want), groups)
		}
		gotURLs := []string{}
		for _, r := range gotRecords {
			gotURLs = append(gotURLs, r.GetString("url"))
		}
		for i := range want {
			if gotURLs[i] != want[i] {
				t.Fatalf("group %q = %v, want %v", host, gotURLs, want)
			}
		}
	}
}

func TestSubmitUrls(t *testing.T) {
	rs := newRecordingServer(t, http.StatusOK)
	in := newTestIndexNow(t, nil, rs.server.URL, IndexNowConfig{})

	urls := []string{"https://example.com/a", "https://example.com/b"}

	status := in.submitUrls(urls)
	if status != OutboxStatus(http.StatusOK) {
		t.Fatalf("submitUrls() = %d, want %d", status, http.StatusOK)
	}

	if hits := rs.hits(); hits != 1 {
		t.Fatalf("expected 1 request, got %d", hits)
	}
	if ct := rs.contentType(); ct != "application/json; charset=utf-8" {
		t.Fatalf("unexpected Content-Type: %q", ct)
	}

	body := rs.body()
	if body["host"] != "https://example.com" {
		t.Fatalf("unexpected host: %v", body["host"])
	}
	if body["key"] != "test-api-key" {
		t.Fatalf("unexpected key: %v", body["key"])
	}
	urlList, ok := body["urlList"].([]any)
	if !ok || len(urlList) != 2 || urlList[0] != urls[0] || urlList[1] != urls[1] {
		t.Fatalf("unexpected urlList: %v", body["urlList"])
	}
}

func TestSubmitUrlsResponseCodes(t *testing.T) {
	for _, code := range []int{200, 204, 400, 403, 422, 429, 500, 503} {
		t.Run(strconv.Itoa(code), func(t *testing.T) {
			rs := newRecordingServer(t, code)
			in := newTestIndexNow(t, nil, rs.server.URL, IndexNowConfig{})

			if got := in.submitUrls([]string{"https://example.com"}); got != OutboxStatus(code) {
				t.Fatalf("submitUrls() = %d, want %d", got, code)
			}
		})
	}
}

func TestSubmitUrlsTransportError(t *testing.T) {
	in := newTestIndexNow(t, nil, "http://127.0.0.1:1", IndexNowConfig{})
	in.httpClient = &http.Client{Transport: failingTransport{}}

	if got := in.submitUrls([]string{"https://example.com"}); got != OutboxStatusError {
		t.Fatalf("submitUrls() = %d, want %d", got, OutboxStatusError)
	}
}

func TestCreateOutboxTable(t *testing.T) {
	app := newTestApp(t)
	newTestIndexNow(t, app, "", IndexNowConfig{})

	if ok := createOutboxTable(app, defaultCollectionName); !ok {
		t.Fatal("expected createOutboxTable to succeed")
	}

	collection, err := app.FindCollectionByNameOrId(defaultCollectionName)
	if err != nil {
		t.Fatalf("expected the collection to exist: %v", err)
	}

	for _, name := range []string{"url", "status", "created", "updated"} {
		if collection.Fields.GetByName(name) == nil {
			t.Fatalf("expected the %q field to exist", name)
		}
	}

	indexed := false
	for _, index := range collection.Indexes {
		if strings.Contains(index, "idx_outbox_pending_url") {
			indexed = true
			break
		}
	}
	if !indexed {
		t.Fatal("expected the pending url unique index to exist")
	}

	// subsequent calls are no-ops
	if ok := createOutboxTable(app, defaultCollectionName); !ok {
		t.Fatal("expected createOutboxTable to be idempotent")
	}
}

func TestPing(t *testing.T) {
	app := newTestApp(t)
	newTestIndexNow(t, app, "", IndexNowConfig{})
	stopFlushTimer(t)

	Ping("https://example.com/page")

	records := findOutboxRecords(t, app, "status = 0")
	if len(records) != 1 {
		t.Fatalf("expected 1 pending record, got %d", len(records))
	}
	if url := records[0].GetString("url"); url != "https://example.com/page" {
		t.Fatalf("unexpected url: %q", url)
	}

	// a repeated ping refreshes the pending record instead of duplicating it
	Ping("https://example.com/page")
	if records := findOutboxRecords(t, app, ""); len(records) != 1 {
		t.Fatalf("expected the pending record to be upserted, got %d records", len(records))
	}

	// another url gets its own record
	Ping("https://example.com/other")
	if records := findOutboxRecords(t, app, ""); len(records) != 2 {
		t.Fatalf("expected 2 pending records, got %d", len(records))
	}

	// the debounced flush must be scheduled
	instance.mu.Lock()
	timerSet := instance.timer != nil
	instance.mu.Unlock()
	if !timerSet {
		t.Fatal("expected the flush timer to be scheduled")
	}
}

func TestPingSkipsWithoutApiKey(t *testing.T) {
	app := newTestApp(t)
	newTestIndexNow(t, app, "", IndexNowConfig{})
	instance.config.ApiKey = ""

	Ping("https://example.com/page")

	if records := findOutboxRecords(t, app, ""); len(records) != 0 {
		t.Fatalf("expected no records without an api key, got %d", len(records))
	}
}

func TestPingSkipsWithoutInitialization(t *testing.T) {
	savedApp := instance.app
	instance.app = nil
	t.Cleanup(func() { instance.app = savedApp })

	// must not panic and must not reach the db
	Ping("https://example.com/page")
}

func TestInitWithConfigFillsDefaults(t *testing.T) {
	app := newTestApp(t)

	InitWithConfig(app, IndexNowConfig{ApiKey: "secret"})

	want := IndexNowConfig{
		CollectionName:  defaultCollectionName,
		ApiKey:          "secret",
		Endpoint:        defaultEndpoint,
		FlushDelay:      defaultFlushDelay,
		BatchSize:       defaultBatchSize,
		ThrottlingDelay: defaultThrottlingDelay,
		MaxRetryAge:     defaultMaxRetryAge,
		MaxRecordAge:    defaultMaxRecordAge,
	}
	if instance.config != want {
		t.Fatalf("config = %+v, want %+v", instance.config, want)
	}
	if instance.app != app {
		t.Fatal("expected the app to be stored in the instance")
	}
	if instance.httpClient == nil {
		t.Fatal("expected the http client to be initialized")
	}

	jobs := map[string]string{}
	for _, job := range app.Cron().Jobs() {
		jobs[job.Id()] = job.Expression()
	}
	if expr, ok := jobs[retryCronJobId]; !ok || expr != retryCronExpr {
		t.Fatalf("missing or invalid %s cron job: %q", retryCronJobId, expr)
	}
	if expr, ok := jobs[cleanupCronJobId]; !ok || expr != cleanupCronExpr {
		t.Fatalf("missing or invalid %s cron job: %q", cleanupCronJobId, expr)
	}
}

func TestInitWithConfigKeepsCustomValues(t *testing.T) {
	app := newTestApp(t)

	config := IndexNowConfig{
		CollectionName:  "customOutbox",
		ApiKey:          "secret",
		Endpoint:        "http://127.0.0.1:1",
		FlushDelay:      time.Minute,
		BatchSize:       7,
		ThrottlingDelay: time.Second,
		MaxRetryAge:     time.Hour,
		MaxRecordAge:    2 * time.Hour,
	}
	InitWithConfig(app, config)

	if instance.config != config {
		t.Fatalf("config = %+v, want %+v", instance.config, config)
	}
}

func TestInitOnServeCreatesCollection(t *testing.T) {
	app := newTestApp(t)

	InitWithConfig(app, IndexNowConfig{
		CollectionName: "customOutbox",
		ApiKey:         "secret",
		Endpoint:       "http://127.0.0.1:1",
	})

	if _, err := app.FindCollectionByNameOrId("customOutbox"); err == nil {
		t.Fatal("the collection must not exist before OnServe")
	}

	if err := app.OnServe().Trigger(&core.ServeEvent{App: app}); err != nil {
		t.Fatalf("failed to trigger OnServe: %v", err)
	}

	if _, err := app.FindCollectionByNameOrId("customOutbox"); err != nil {
		t.Fatalf("expected the collection to be created on serve: %v", err)
	}
}

func TestInitCreateHookSchedulesFlush(t *testing.T) {
	app := newTestApp(t)
	stopFlushTimer(t)

	InitWithConfig(app, IndexNowConfig{
		ApiKey:     "secret",
		Endpoint:   "http://127.0.0.1:1", // never called
		FlushDelay: time.Hour,            // never fires within the test
	})

	if ok := createOutboxTable(app, defaultCollectionName); !ok {
		t.Fatal("failed to create the outbox collection")
	}

	mustCreateOutboxRecord(t, app, "https://example.com/a", OutboxStatusPending)

	instance.mu.Lock()
	timerSet := instance.timer != nil
	instance.mu.Unlock()
	if !timerSet {
		t.Fatal("expected the record create hook to schedule a flush")
	}
}
