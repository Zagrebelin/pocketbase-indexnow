package indexnow

import (
	"bytes"
	"encoding/json/v2"
	"io"
	"log/slog"
	"net/http"
	neturl "net/url"
	"sync"
	"time"

	"github.com/pocketbase/dbx"
	"github.com/pocketbase/pocketbase/core"
	"github.com/pocketbase/pocketbase/tools/types"
)

type (
	OutboxStatus int
)

const (
	OutboxStatusPending OutboxStatus = 0
	OutboxStatusError   OutboxStatus = -1
)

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
	// IndexNow only accepts URLs of a single host per request, so group the
	// chunk by host and submit each group separately.
	groups := groupByHost(records)

	for _, recs := range groups {
		err := in.sendSingleHostChunk(app, recs)
		if err != nil {
			return err
		}
	}
	return nil
}

func (in *indexNow) sendSingleHostChunk(app core.App, recs []*core.Record) error {
	urls := make([]string, 0, len(recs))
	ids := make([]any, 0, len(recs))
	for _, record := range recs {
		urls = append(urls, record.GetString("url"))
		ids = append(ids, record.Id)
	}

	// 429 throttling gate: wait out the backoff before sending
	in.mu.Lock()
	nextAllowedAt := in.nextAllowedAt
	in.mu.Unlock()
	if wait := time.Until(nextAllowedAt); wait > 0 {
		in.logger.Warn("IndexNow throttling gate active", "wait", wait.String())
		time.Sleep(wait)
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

// groupByHost splits the records by their host, returning a
// mapping of host -> records. This is needed because IndexNow accepts only
// URLs of a single host per request.
func groupByHost(records []*core.Record) map[string][]*core.Record {
	groups := make(map[string][]*core.Record)
	for _, record := range records {
		url := record.GetString("url")
		host := hostOf(url)
		groups[host] = append(groups[host], record)
	}
	return groups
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

// cleanup removes outbox records older than MaxRecordAge.
// It runs periodically via the app cron job.
func (in *indexNow) cleanup(app core.App) {
	cutoff := types.NowDateTime().Add(-in.config.MaxRecordAge)

	res, err := app.DB().Delete(
		in.config.CollectionName,
		dbx.NewExp("created < {:cutoff}", dbx.Params{"cutoff": cutoff}),
	).Execute()
	if err != nil {
		in.logger.Error("Failed to cleanup indexnow outbox records",
			"error", err,
		)
		return
	}

	deleted, _ := res.RowsAffected()
	if deleted > 0 {
		in.logger.Info("IndexNow outbox cleanup", "deleted", deleted)
	}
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
