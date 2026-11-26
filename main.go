package indexnow

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	neturl "net/url"
	"sync"
	"time"

	"github.com/pocketbase/dbx"
	"github.com/pocketbase/pocketbase/core"
	"github.com/pocketbase/pocketbase/tools/security"
	"github.com/pocketbase/pocketbase/tools/types"
)

const (
	defaultCollectionName  = "indexnowOutbox"
	defaultEndpoint        = "https://api.indexnow.org/indexnow"
	defaultFlushDelay      = 10 * time.Second
	defaultBatchSize       = 10000
	defaultThrottlingDelay = 10 * time.Second
	defaultMaxRetryAge     = 24 * time.Hour

	retryCronJobId = "indexnowRetry"
	retryCronExpr  = "* * * * *" // every minute
)

type IndexNowConfig struct {
	CollectionName  string
	ApiKey          string
	Endpoint        string
	FlushDelay      time.Duration
	BatchSize       int
	ThrottlingDelay time.Duration
	MaxRetryAge     time.Duration
}

type indexNow struct {
	app    core.App
	config IndexNowConfig
	logger *slog.Logger

	httpClient    *http.Client
	mu            sync.Mutex // guards the flush timer and the 429 gate
	timer         *time.Timer
	flushMu       sync.Mutex // serializes flush runs
	nextAllowedAt time.Time  // 429 throttling gate
}

var instance indexNow

func Init(app core.App, apiKey string) {
	InitWithConfig(app, IndexNowConfig{
		CollectionName: defaultCollectionName,
		ApiKey:         apiKey,
		Endpoint:       defaultEndpoint,
	})
}

func InitWithConfig(app core.App, config IndexNowConfig) {
	if config.CollectionName == "" {
		config.CollectionName = defaultCollectionName
	}
	if config.Endpoint == "" {
		config.Endpoint = defaultEndpoint
	}
	if config.BatchSize == 0 {
		config.BatchSize = defaultBatchSize
	}
	if config.FlushDelay == 0 {
		config.FlushDelay = defaultFlushDelay
	}
	if config.ThrottlingDelay == 0 {
		config.ThrottlingDelay = defaultThrottlingDelay
	}
	if config.MaxRetryAge == 0 {
		config.MaxRetryAge = defaultMaxRetryAge
	}

	app.OnServe().BindFunc(func(se *core.ServeEvent) error {
		createOutboxTable(se.App, config.CollectionName)
		return se.Next()
	})

	instance = indexNow{
		app:        app,
		config:     config,
		logger:     app.Logger().With("module", "indexnow"),
		httpClient: &http.Client{Timeout: 30 * time.Second},
	}

	app.OnRecordAfterCreateSuccess(config.CollectionName).BindFunc(instance.onOutboxCreate)

	// periodic retry of temporarily failed records
	app.Cron().MustAdd(retryCronJobId, retryCronExpr, func() {
		instance.retryFailed(instance.app)
	})

	instance.logger.Info("Installed indexnow outbox", "collection", config.CollectionName)
}

func Ping(url string) {
	if instance.app == nil {
		return
	}
	if instance.config.ApiKey == "" {
		return
	}

	now := types.NowDateTime()

	id, err := security.RandomStringByRegex(`[a-z0-9]{15}`)
	if err != nil {
		instance.logger.Error("Failed to generate indexnow record id",
			"url", url,
			"error", err,
		)
		return
	}

	// atomic upsert: create a fresh pending record for the url, or
	// refresh the existing one (arbiter: partial unique index)
	query := fmt.Sprintf(`
		INSERT INTO [[%s]] (id, url, status, created, updated)
		VALUES ({:id}, {:url}, 0, {:now}, {:now})
		ON CONFLICT (url) WHERE status = 0 DO UPDATE SET created = {:now}, updated = {:now}
	`, instance.config.CollectionName)
	_, err = instance.app.DB().NewQuery(query).Bind(dbx.Params{
		"id":  id,
		"url": url,
		"now": now,
	}).Execute()
	if err != nil {
		instance.logger.Error("Failed to add indexnow outbox record",
			"url", url,
			"error", err,
		)
		return
	}

	// raw sql bypasses the create hook - schedule the flush manually
	instance.scheduleFlush(instance.app)
}

func createOutboxTable(app core.App, collectionName string) bool {
	_, err := app.FindCollectionByNameOrId(collectionName)
	if err == nil {
		return true
	}
	if err.Error() != "sql: no rows in result set" {
		instance.logger.Error("Unable to find collection",
			"collection", collectionName,
			"err", err,
		)
		return false
	}
	collection := core.NewBaseCollection(collectionName)
	collection.Fields.Add(
		&core.TextField{
			Name: "url",
		},
		&core.NumberField{
			Name:    "status",
			OnlyInt: true,
		},
		&core.AutodateField{
			Name:     "created",
			OnCreate: true,
		},
		&core.AutodateField{
			Name:     "updated",
			OnUpdate: true,
			OnCreate: true,
		},
	)

	// guarantee no duplicated pending urls at the db level
	collection.Indexes = append(collection.Indexes,
		"CREATE UNIQUE INDEX `idx_outbox_pending_url` ON `"+collectionName+"` (`url`) WHERE `status` = 0")

	err = app.Save(collection)
	if err != nil {
		instance.logger.Error("Failed to init indexnow outbox table",
			"error", err,
		)
		return false
	}
	return true
}

func (in *indexNow) onOutboxCreate(e *core.RecordEvent) error {
	in.scheduleFlush(e.App)
	return e.Next()
}

// scheduleFlush (re)starts the batch flush timer, debouncing on
// every newly created outbox record.
func (in *indexNow) scheduleFlush(app core.App) {
	in.mu.Lock()
	defer in.mu.Unlock()
	if in.timer != nil {
		in.timer.Stop()
	}
	in.timer = time.AfterFunc(in.config.FlushDelay, func() {
		in.flush(app)
	})
}

// flush submits all pending outbox records to IndexNow in batches
// and stores the response code in their status field.
func (in *indexNow) flush(app core.App) {
	in.flushMu.Lock()
	defer in.flushMu.Unlock()

	for {
		records, err := app.FindRecordsByFilter(
			in.config.CollectionName,
			"status = 0",
			"created",
			in.config.BatchSize,
			0,
		)
		if err != nil {
			in.logger.Error("Failed to load pending indexnow outbox records",
				"error", err,
			)
			return
		}
		if len(records) == 0 {
			return
		}

		if err := in.sendChunk(app, records); err != nil {
			// records stay pending, they will be picked up by the retry job
			return
		}
	}
}

// sendChunk submits a single batch of outbox records to IndexNow
// and stores the response code in their status field.
func (in *indexNow) sendChunk(app core.App, records []*core.Record) error {
	// 429 throttling gate: wait out the backoff before sending
	in.mu.Lock()
	nextAllowedAt := in.nextAllowedAt
	in.mu.Unlock()
	if wait := time.Until(nextAllowedAt); wait > 0 {
		in.logger.Warn("IndexNow throttling gate active", "wait", wait.String())
		time.Sleep(wait)
	}

	urls := make([]string, 0, len(records))
	ids := make([]any, 0, len(records))
	for _, record := range records {
		urls = append(urls, record.GetString("url"))
		ids = append(ids, record.Id)
	}

	status := in.submitUrls(urls)

	if status == http.StatusTooManyRequests {
		// engage the throttling gate for subsequent batches
		in.mu.Lock()
		in.nextAllowedAt = time.Now().Add(in.config.ThrottlingDelay)
		in.mu.Unlock()
	}

	_, err := app.DB().Update(
		in.config.CollectionName,
		dbx.Params{"status": int(status), "updated": types.NowDateTime()},
		dbx.In("id", ids...),
	).Execute()
	if err != nil {
		in.logger.Error("Failed to update indexnow outbox statuses",
			"error", err,
		)
		return err
	}

	if status >= 200 && status < 300 {
		in.logger.Info("IndexNow batch sent",
			"urls", len(urls),
			"http_status", int(status),
		)
	} else {
		in.logger.Warn("IndexNow batch failed",
			"urls", len(urls),
			"http_status", int(status),
		)
	}
	return nil
}

// retryFailed re-sends temporarily failed outbox records (network errors,
// 429, 5xx) that are still within the retry window. It runs periodically
// via the app cron job. Permanent client errors (400, 403, 422) and
// successful sends are never retried.
func (in *indexNow) retryFailed(app core.App) {
	in.flushMu.Lock()
	defer in.flushMu.Unlock()

	cutoff := types.NowDateTime().Add(-in.config.MaxRetryAge)
	records, err := app.FindRecordsByFilter(
		in.config.CollectionName,
		"(status < 0 || status = 429 || status >= 500) && created > {:cutoff}",
		"created",
		in.config.BatchSize,
		0,
		dbx.Params{"cutoff": cutoff},
	)
	if err != nil {
		in.logger.Error("Failed to load indexnow retry candidates",
			"error", err,
		)
		return
	}
	if len(records) == 0 {
		return
	}

	in.logger.Info("IndexNow retry run", "records", len(records))
	_ = in.sendChunk(app, records)
}

// submitUrls submits the urls to the IndexNow endpoint and
// returns the HTTP response code, or OutboxStatusError on transport errors.
func (in *indexNow) submitUrls(urls []string) OutboxStatus {
	body, err := json.Marshal(map[string]any{
		"host":    hostOf(urls[0]),
		"key":     in.config.ApiKey,
		"urlList": urls,
	})
	if err != nil {
		return OutboxStatusError
	}

	resp, err := in.httpClient.Post(in.config.Endpoint, "application/json; charset=utf-8", bytes.NewReader(body))
	if err != nil {
		return OutboxStatusError
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)

	return OutboxStatus(resp.StatusCode)
}

// hostOf returns the scheme://host part of the url as required
// by the IndexNow "host" request field.
func hostOf(rawUrl string) string {
	u, err := neturl.Parse(rawUrl)
	if err != nil || u.Host == "" {
		return rawUrl
	}
	return u.Scheme + "://" + u.Host
}
