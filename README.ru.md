# pocketbase-indexnow

PocketBase-пакет `indexnow`: отправка URL в [IndexNow](https://www.indexnow.org/) через outbox-таблицу. `Ping(url)` кладёт URL в очередь, фоновые механизмы батчами отправляют их в IndexNow, ретраят временные ошибки и чистят старьё.

## Возможности

- атомарный upsert с дедупликацией (partial unique index на pending-URL)
- debounce-батчинг: урлы копятся N секунд и уходят одним POST-запросом
- троттлинг-гейт: после 429 последующие батчи ждут `ThrottlingDelay`
- cron-ретрай временных ошибок раз в минуту
- cron-очистка старых записей раз в час
- в таблице сохраняется HTTP-код ответа IndexNow

## Установка

Требования: **Go >= 1.27** (используется `encoding/json/v2`), **PocketBase >= v0.39**.

```sh
go get github.com/Zagrebelin/pocketbase-indexnow
```

Совет: после публикации проставьте тег релиза (например, `v0.1.0`), чтобы `go get` резолвил стабильную версию, а не псевдоверсию коммита.

Альтернатива — просто скопировать папку пакета (`.go`-файлы + `go.mod`-зависимость pocketbase) в свой проект.

## Использование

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

`Init` нужно вызвать **до** `app.Start()`. Он:

- регистрирует `OnServe`-хук: создаёт коллекцию `indexnowOutbox` и частичный unique-индекс, если их ещё нет;
- вешает хук на создание записей (debounce-таймер);
- регистрирует cron-джобы ретрая и очистки.

Отправка URL из любого места (HTTP-хендлеры, хуки, фоновые задачи):

```go
indexnow.Ping("https://example.com/page")
```

`Ping` не паникует и не возвращает ошибок — всё пишется в лог. Повторный `Ping` того же URL, пока он в очереди, не создаёт дубль, а обновляет `created` записи.

### Конфигурация

```go
indexnow.InitWithConfig(app, indexnow.IndexNowConfig{
    ApiKey:          "your-key",
    CollectionName:  "indexnowOutbox",              // имя outbox-коллекции
    Endpoint:        "https://api.indexnow.org/indexnow",
    FlushDelay:      10 * time.Second,              // debounce: пауза после последнего Ping
    BatchSize:       10000,                         // URL в одном запросе (лимит IndexNow)
    ThrottlingDelay: 10 * time.Second,              // пауза после 429
    MaxRetryAge:     24 * time.Hour,                // ретраить записи не старее этого
    MaxRecordAge:    7 * 24 * time.Hour,            // удалять записи старее этого
})
```

Все поля опциональны, нулевые заменяются дефолтами.

### Таблица `indexnowOutbox`

| Поле      | Тип   | Смысл                                             |
|-----------|-------|---------------------------------------------------|
| `url`     | text  | отправляемый URL                                   |
| `status`  | int   | `0` — в очереди; HTTP-код ответа; `-1` — сетевая ошибка |
| `created` | date  | время последнего Ping'а (обновляется дедупом)      |
| `updated` | date  | время последней отправки                           |

Индекс: `UNIQUE (url) WHERE status = 0` — гарантирует отсутствие дубликатов в очереди.

### Cron-джобы

- **`indexnowRetry`** — каждую минуту: повторная отправка временно проваленных записей (`-1`, `429`, `>= 500`) в пределах `MaxRetryAge`. Перманентные ошибки клиента (`400`, `403`, `422`) и успешные отправки не ретраятся.
- **`indexnowCleanup`** — ежечасно: удаляет записи старше `MaxRecordAge`.

### Со стороны сайта

По протоколу IndexNow ключ должен быть подтверждён файлом `https://<host>/<key>.txt` на самом пингуемом сайте — плагин этого не делает, позаботьтесь об этом отдельно. Подробнее о ключах и верификации: [https://www.indexnow.org/faq#api-key-and-verification](https://www.indexnow.org/faq#api-key-and-verification).

## Разработка

- `go build ./... && go vet ./... && gofmt -l .` — базовые проверки
- `runner.go` — тестовый запуск (пакет `indexnow`, поэтому `go run .` из корня не сработает — запускайте через IDE или временно смените пакет)
- смоук-тесты — ad-hoc `*_test.go` на `tests.NewTestApp` + локальный `httptest`-сервер (без внешней сети); после прогона файл удаляется
