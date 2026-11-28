package indexnow

import (
	"fmt"
	"net/http"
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
	defaultMaxRecordAge    = 7 * 24 * time.Hour

	retryCronJobId   = "indexnowRetry"
	retryCronExpr    = "* * * * *" // every minute
	cleanupCronJobId = "indexnowCleanup"
	cleanupCronExpr  = "0 * * * *" // hourly
)

type IndexNowConfig struct {
	CollectionName  string
	ApiKey          string
	Endpoint        string
	FlushDelay      time.Duration
	BatchSize       int
	ThrottlingDelay time.Duration
	MaxRetryAge     time.Duration
	MaxRecordAge    time.Duration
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
	if config.MaxRecordAge == 0 {
		config.MaxRecordAge = defaultMaxRecordAge
	}

	app.OnServe().BindFunc(func(se *core.ServeEvent) error {
		if !createOutboxTable(se.App, config.CollectionName) {
			return se.Next()
		}
		// flush any pending records left over from a previous run, so
		// URLs that were queued before a restart are not lost permanently.
		// Runs in a goroutine so it does not block server startup.
		go instance.flush(se.App)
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

	// periodic cleanup of old outbox records
	app.Cron().MustAdd(cleanupCronJobId, cleanupCronExpr, func() {
		instance.cleanup(instance.app)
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
