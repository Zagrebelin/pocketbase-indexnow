# pocketbase-indexnow

A PocketBase package `indexnow`: submits URLs to [IndexNow](https://www.indexnow.org/) through an outbox collection. `Ping(url)` puts a URL into the queue, while background jobs send accumulated URLs to IndexNow in batches, retry temporary failures and clean up old records.

## Features

- atomic upsert with deduplication (partial unique index on pending URLs)
- debounce batching: URLs accumulate for N seconds and go out in a single POST request
- throttling gate: after a 429, subsequent batches wait for `ThrottlingDelay`
- cron retry of temporary failures every minute
- cron cleanup of old records every hour
- the IndexNow HTTP response code is stored in the table

## Installation

Requirements: **Go >= 1.27** (uses `encoding/json/v2`), **PocketBase >= v0.39**.

```sh
go get github.com/Zagrebelin/pocketbase-indexnow
```

Tip: after publishing, tag a release (e.g. `v0.1.0`) so that `go get` resolves a stable version instead of a commit pseudo-version.

Alternatively, copy the package folder (the `.go` files plus the pocketbase dependency in `go.mod`) into your project.

## Usage

```go
package main

import (
    "github.com/pocketbase/pocketbase"
    "github.com/Zagrebelin/pocketbase-indexnow"
)

func main() {
    app := pocketbase.New()

    indexnow.Init(app, "your-indexnow-api-key")

    app.Start()
}
```

`Init` must be called **before** `app.Start()`. It:

- registers an `OnServe` hook that creates the `indexnowOutbox` collection and the partial unique index if they do not exist yet, and flushes any pending records left over from a previous run (so URLs queued before a restart are not lost);
- attaches a hook to record creation (the debounce timer);
- registers the retry and cleanup cron jobs.

Submit URLs from anywhere (HTTP handlers, hooks, background jobs):

```go
indexnow.Ping("https://example.com/page")
```

`Ping` does not panic and does not return errors — everything is written to the log. Repeated `Ping` calls for the same URL while it is still queued do not create a duplicate; they refresh the record's `created` timestamp instead.

### Configuration

```go
indexnow.InitWithConfig(app, indexnow.IndexNowConfig{
    ApiKey:          "your-key",
    CollectionName:  "indexnowOutbox",              // name of the outbox collection
    Endpoint:        "https://api.indexnow.org/indexnow",
    FlushDelay:      10 * time.Second,              // debounce: pause after the last Ping
    BatchSize:       10000,                         // URLs per request (the IndexNow limit)
    ThrottlingDelay: 10 * time.Second,              // pause after a 429
    MaxRetryAge:     24 * time.Hour,                // retry records no older than this
    MaxRecordAge:    7 * 24 * time.Hour,            // delete records older than this
})
```

All fields are optional; zero values are replaced with defaults.

### The `indexnowOutbox` collection

| Field     | Type | Meaning                                              |
|-----------|------|------------------------------------------------------|
| `url`     | text | the URL to submit                                     |
| `status`  | int  | `0` — queued; otherwise the HTTP response code; `-1` — network error |
| `created` | date | time of the last Ping (refreshed by deduplication)    |
| `updated` | date | time of the last submit                               |

Index: `UNIQUE (url) WHERE status = 0` — guarantees there are no duplicates in the queue.

### Cron jobs

- **`indexnowRetry`** — every minute: re-submits temporarily failed records (`-1`, `429`, `>= 500`) within `MaxRetryAge`. Permanent client errors (`400`, `403`, `422`) and successful submissions are never retried.
- **`indexnowCleanup`** — hourly: deletes records older than `MaxRecordAge`.

### On the website side

The IndexNow protocol requires the key to be verified by hosting the file `https://<host>/<key>.txt` on the pinged site itself — the plugin does not do this, so take care of it separately. See the FAQ on keys and verification: [https://www.indexnow.org/faq#api-key-and-verification](https://www.indexnow.org/faq#api-key-and-verification).

## Development

- `go build ./... && go vet ./... && gofmt -l .` — the basic checks
- `runner.go` — a test run entry point (the package is `indexnow`, so `go run .` from the repo root will not work — run it via your IDE or temporarily change the package)
- smoke tests are ad-hoc `*_test.go` files built on `tests.NewTestApp` plus a local `httptest` server (no external network); the file is deleted after the run
