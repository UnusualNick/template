# TripGo — лабораторная работа №4

Сервис поездок курса «Разработка микросервисов на Go». HTTP API из предыдущих работ остаётся; ЛР4 добавляет gRPC-транспорт, gRPC-клиент Push Service, событие о завершении поездки и обработку команд создания поездок из Redpanda. Оба входящих транспорта должны вызывать одни и те же usecase. Контракты и требования: [задание ЛР4](https://github.com/course-go-autumn-2026/course/blob/main/homework/tasks/04-grpc-and-events/README.md) и [контракт событий](https://github.com/course-go-autumn-2026/course/blob/main/homework/contracts/events/README.md).

> Документ описывает устройство и порядок проверки ЛР4. Команды создания поездки, повторной доставки и DLQ проверены вручную в изолированных PostgreSQL и Redpanda; [снимок DLQ в Redpanda Console](<docs/evidence/lab4-dlq.png>) показывает реальную запись с причиной ошибки и исходным offset. [Историческая проверка телеметрии ЛР2](<docs/observability.md>) не является доказательством работы ЛР4.

## Окружение и запуск

Нужны Go 1.24+, `tripgoctl`, PostgreSQL, observability, Push Service и Redpanda. Конфигурация `environment.toml` соответствует ЛР4: `lab = 4`, компоненты `postgres`, `observability`, `push`, `redpanda`. Для `make generate` нужен внешний `protoc` с доступными protobuf-include (либо совместимый компилятор через `PROTOC`); генераторы Go собираются из версий модуля. Для `make lint` нужен golangci-lint v2.15.0.

Выполните этот блок **из корня репозитория в одном и том же Bash-сеансе**. После `tripgoctl environment start` проверьте, что появился `.env`; `tripgoctl connect` сообщает адреса сервисов, URL Redpanda Console и готовые команды `rpk`. Файл `.env` от `tripgoctl` задаёт адреса окружения, но не все обязательные настройки приложения: в частности, в нём может не быть `HTTP_READ_TIMEOUT` и `POSITION_STREAM_BUFFER_SIZE`. Поэтому сначала экспортируйте значения из `.env.example`, затем перекройте их значениями из `.env` через `set -a`:

```bash
tripgoctl cluster start
tripgoctl environment start
tripgoctl connect

set -a
. ./.env.example
. ./.env
set +a

make generate
make migrate
make run
```

`make run` занимает терминал. В новом терминале для команд с `$BROKER_BROKERS` повторите `set -a; . ./.env.example; . ./.env; set +a`. Не пытайтесь запускать сервис лишь с `.env`: например, `HTTP_READ_TIMEOUT` там может отсутствовать. `.env` и `.tripgo/` — локальные данные окружения, не добавляйте их в Git. После работы остановите сервис `Ctrl-C` и закройте сеанс Bash с экспортированными переменными; в следующем сеансе загрузите файлы заново, чтобы не использовать адреса старого окружения. Не применяйте `make migrate-down` к базе с нужными данными.

| Команда | Назначение |
|---|---|
| `make generate` | сгенерировать Go-код из `contracts/proto/trip/v1/trip_service.proto`, `contracts/proto/push/v1/push.proto`, HTTP OpenAPI и моки; результат protobuf — `internal/generated/{trip,push}/v1/` |
| `make migrate` | применить миграции к `DATABASE_URL` |
| `make run` / `make build` | запустить сервис / собрать пакеты |
| `make test` | unit-тесты с race detector и покрытием |
| `make test-integration` | прежние PostgreSQL-тесты с **отдельной** тестовой `DATABASE_URL`; откажется работать, если указаны `LAB4_TEST_*` |
| `make test-lab4-integration` | мигрировать **только** изолированную `LAB4_TEST_DATABASE_URL` и проверить Kafka→PostgreSQL на `LAB4_TEST_BROKER_BROKERS`; откажется работать при совпадении с `DATABASE_URL` |
| `make lint` | запустить golangci-lint |

## Конфигурация ЛР4

Значения без адресов сервисов находятся в `.env.example`; **актуальные** `DATABASE_URL`, `PUSH_GRPC_ADDR`, `BROKER_BROKERS` и адрес OTLP берите из сгенерированного `.env`. Настройки приложения обязательны при запуске; `PUSH_HTTP_URL` больше не выбирает транспорт — Push-гейтвей здесь только gRPC.

| Переменная | Локальное значение / источник | Назначение |
|---|---|---|
| `HTTP_ADDR` | `:8080` | HTTP API, `/health`, `/ready` |
| `GRPC_ADDR` | `:9091` | gRPC-сервер поездок |
| `POSITION_STREAM_BUFFER_SIZE` | `64` | ограниченный буфер новых точек **на подписчика** `WatchTripPositions` |
| `PUSH_GRPC_ADDR` | `.env` от `tripgoctl` (пример `localhost:9095`) | адрес gRPC Push Service |
| `PUSH_REQUEST_TIMEOUT` | `1s` | дедлайн отдельного RPC к Push |
| `BROKER_BROKERS` | `.env` от `tripgoctl` | адреса брокеров Redpanda |
| `BROKER_REQUEST_TIMEOUT` | `5s` | предел времени publish, DLQ и commit операций с брокером |
| `TRIP_EVENTS_TOPIC` | `trip.events.v1` | исходящие завершения |
| `TRIP_COMMANDS_TOPIC` | `trip.commands.v1` | входящие команды |
| `TRIP_COMMANDS_DLQ_TOPIC` | `trip.commands.v1.dlq` | необработанные команды |
| `CONSUMER_GROUP` | `trip-service` | группа консьюмера |
| `DATABASE_URL` | `.env` от `tripgoctl` | DSN PostgreSQL, нужен и для миграций |

Остальные параметры `.env.example`: `HTTP_*_TIMEOUT`, `LOG_LEVEL`, `SHUTDOWN_TIMEOUT`, `DATABASE_*`, `POSITION_*`, `OTEL_*`. Адреса и пароли в локальных `.env` не публикуйте. `PUSH_ADMIN_URL` относится к администрированию заглушки и самим Trip Service не используется.

## Почему пакеты устроены так

`internal/domain` не импортирует транспорт, SQL или телеметрию. Usecase объявляют нужные им интерфейсы репозитория и транзакций; `internal/container` связывает эти интерфейсы с реализациями и собирает HTTP, gRPC и consumer. Направление зависимостей идёт от адаптеров к правилам поездки, а не наоборот.

`internal/storage/postgres` объединяет репозитории и `TxManager`, хотя в примерной раскладке курса они лежат в разных частях `infra`. Они оба работают с одним `pgx`-пулом: `TxManager` передаёт репозиториям через контекст исполнитель текущей транзакции или пул. Так создание поездки и запись `command_id` используют одну транзакцию без SQL-типов в usecase; разделение этих реализаций по папкам добавило бы связь между инфраструктурными пакетами, но не изменило границу usecase.

`internal/observability` вынесен отдельно от `infra`, потому что его OTLP-настройка и инструменты для HTTP, pgx и сообщений используются в нескольких адаптерах. Держать их рядом с PostgreSQL или брокером означало бы привязать общую телеметрию к одному из них. Kafka producer/consumer находятся в `internal/infra/kafka` как адаптер брокера. Ни usecase, ни domain не импортируют эти реализации: подключение остаётся задачей `container`.

## API: HTTP и gRPC

HTTP OpenAPI находится в `contracts/openapi/trip-service.openapi.yaml`. HTTP возвращает ошибки в формате RFC 9457 `application/problem+json`; `GET /health` не обращается к БД, `GET /ready` проверяет БД.

| Операция | HTTP | gRPC `tripgo.trip.v1.TripService` |
|---|---|---|
| создать поездку | `POST /api/v1/trips` → `201` | `CreateTrip` → `Trip` |
| прочитать поездку | `GET /api/v1/trips/{tripId}` → `200` | `GetTrip` → `Trip` |
| завершить поездку | `POST /api/v1/trips/{tripId}/finish` → `200` | `FinishTrip` → `Trip` |
| добавить точку | `POST /api/v1/trips/{tripId}/positions` → `201` | `AddPosition` → `Position` |
| получить маршрут | `GET /api/v1/trips/{tripId}/positions` → `200` | `ListPositions` → `ListPositionsResponse` |
| подписаться на новые точки (бонус) | — | `WatchTripPositions` → поток `Position` |

`WatchTripPositions` отправляет **новые** сохранённые после подписки точки, а не переигрывает историю: для старых точек есть `ListPositions`. Несколько клиентов одной поездки получают каждую новую точку независимо. После `FinishTrip`, отключения клиента или остановки сервиса подписка закрывается. При завершении уже накопленные точки отправляются перед `EOF`, но ожидание заблокированного клиента ограничено одной секундой: если отправка не завершилась, поток возвращает `DEADLINE_EXCEEDED`, а не притворяется успешным. Для каждого клиента выделен ограниченный `POSITION_STREAM_BUFFER_SIZE` буфер; переполнение закрывает только медленный поток с `RESOURCE_EXHAUSTED` и не тормозит остальных. Сохранение и завершение по одной поездке сериализуются на границе транспорта, чтобы запись точки перед завершением не обгоняла закрытие потока после коммита.

Контракт gRPC: `contracts/proto/trip/v1/trip_service.proto`. Временные поля — `google.protobuf.Timestamp`, стоимость — `int64` рублей, статус — enum с `TRIP_STATUS_UNSPECIFIED = 0`. Сервер слушает `GRPC_ADDR` рядом с HTTP, включает health/reflection и interceptor'ы recover, логирования, трассировки и метрик. При остановке используется `GracefulStop` в общем shutdown. Proto-типы конвертируются в gRPC-слое и не входят в домен или usecase.

| Причина | gRPC-код | HTTP-код |
|---|---|---|
| ошибка валидации | `INVALID_ARGUMENT` | `400` |
| `ErrTripNotFound` | `NOT_FOUND` | `404` |
| `ErrTripCompleted` | `FAILED_PRECONDITION` | `409` |
| `ErrDriverBusy` | `ALREADY_EXISTS` | `409` |
| другая ошибка | `INTERNAL` | `500` |

Маппинг ошибок должен быть единым для gRPC-слоя. HTTP-ручки и бизнес-правила ЛР3 остаются: поездка может быть активной или завершённой, точку можно сохранить только в активную поездку; маршрут доступен и после завершения. Частичный уникальный индекс запрещает две активные поездки одного водителя, условный `UPDATE` защищает конкурентное завершение.

Для бонуса сквозной трассировки сервер извлекает `W3C TraceContext` из gRPC metadata, клиент Push передаёт его дальше, а producer записывает `traceparent` (и `tracestate`, если он есть) в заголовки Kafka. Consumer извлекает их до спана `consume`; команда с переданным trace-контекстом продолжается в том же трейсе. Контекст не кодируется вручную в JSON-сообщении.

## Push Service

Сканер ищет устаревшие активные поездки с периодом `POSITION_CHECK_INTERVAL`; ограниченные `POSITION_WORKERS` и `POSITION_QUEUE_SIZE` отправляют запрос позиции водителю. Замена HTTP-гейтвея на gRPC не меняет интерфейс для воркера и usecase: при старте создаётся один клиент по `PUSH_GRPC_ADDR`, его соединение переиспользуется; каждый `SendPush` ограничен `PUSH_REQUEST_TIMEOUT` через `context.WithTimeout`. Запрос содержит новый `request_id`, `recipient_id` водителя, тип `REQUEST_POSITION` и `data.trip_id`. Ошибки `UNAVAILABLE`, `DEADLINE_EXCEEDED`, `RESOURCE_EXHAUSTED` различаются в логах и метриках. После успешной записи новой точки её ожидающий запрос отменяется. Клиент закрывается при shutdown после фоновых операций. Локальная заглушка принимает gRPC без TLS; для защищённого окружения клиенту нужно передать `grpc.WithTransportCredentials` с настроенными сертификатами.

## События и команды

Топики используют JSON по [официальному контракту](https://github.com/course-go-autumn-2026/course/blob/main/homework/contracts/events/README.md): время — RFC 3339 UTC, деньги — целые рубли; неизвестные поля входящего сообщения игнорируются, но обязательные поля проверяются.

| Топик | Направление | Ключ | Важные заголовки |
|---|---|---|---|
| `trip.events.v1` | наш producer → внешние потребители | `trip_id` | `event_type: trip.completed`, `event_id`, `content-type: application/json` |
| `trip.commands.v1` | Console → наш consumer (`trip-service`) | `driver_id` | `content-type: application/json` |
| `trip.commands.v1.dlq` | необработанная команда → DLQ | исходный ключ | исходные заголовки плюс `dlq.reason`, `dlq.error`, `dlq.original_topic`, `dlq.original_partition`, `dlq.original_offset`, `dlq.occurred_at` |

Пример тела команды для ручной отправки через Console (замените `command_id` при создании **новой** команды, а для проверки дубля оставьте тем же; ключ сообщения должен быть равен `driver_id`):

```json
{
  "command_id": "3a7c1e55-2f90-4b6d-9a11-6d4e0f2b8c73",
  "user_id": "5cb72c04-7650-45c9-a79b-bcdba0631e0c",
  "driver_id": "8860b315-ec86-42eb-a17c-7c163d721ff5",
  "start_point": {"latitude": 59.9398, "longitude": 30.3146},
  "end_point": {"latitude": 59.9290, "longitude": 30.3626},
  "price": 1450,
  "issued_at": "2026-08-24T12:00:00Z"
}
```

При успешном завершении producer формирует `TripCompletedEvent` (`event_id`, `event_type`, `trip_id`, `user_id`, `driver_id`, `price`, `started_at`, `finished_at`, `occurred_at`) и публикует его синхронно. `event_id` — UUID, созданный один раз для события и совпадающий в теле и заголовке. После **коммита поездки в PostgreSQL, но до публикации/подтверждения Kafka** процесс может остановиться; при ошибке публикации HTTP-клиент всё равно получает `200`, а ошибка попадает в лог и `tripgo.events.published{result="error"}`. Если клиент отключился сразу после коммита, попытка отправки всё равно выполняется в отдельном ограниченном по времени контексте с сохранением trace-контекста. Поэтому событие может потеряться: транзакционного outbox здесь нет, это отдельная задача ЛР5.

Consumer читает `CreateTripCommand` с `command_id`, `user_id`, `driver_id`, `start_point`, `end_point`, `price`, `issued_at`. Ключ `driver_id` оставляет команды одного водителя в одной партиции и сохраняет порядок. Разные партиции обрабатываются параллельно с ограничением, внутри партиции — последовательно. Доставка **at-least-once**: автокоммит отключён, offset коммитится вручную только после успешной обработки, обнаруженного дубля или успешной отправки необработанного сообщения в DLQ. Если сервис упал после обработки, но до коммита offset, сообщение придёт снова.

Для идемпотентности создание поездки и запись `command_id` в inbox-таблицу `processed_commands` выполняются в **одной транзакции** через `TxManager`. Повтор того же `command_id` не создаёт вторую поездку и отмечается метрикой `tripgo.commands.consumed{result="duplicate"}`. Новый `command_id` при занятом водителе — конфликт, а не дубль. Необрабатываемые сообщения, включая невалидный JSON, ошибки валидации или сбои БД, без ретраев уходят в `trip.commands.v1.dlq` как исходные key/value/headers с дополнительными `dlq.*`; после успешной записи в DLQ offset коммитится, чтобы не заблокировать партицию. Ошибка записи в DLQ **не** даёт коммитить offset. В этой работе даже временная ошибка БД приводит к DLQ: это упрощение, сообщение нужно разбирать отдельно. Consumer завершает текущую пачку в пределах общего `SHUTDOWN_TIMEOUT`; по истечении бюджета незавершённый offset не коммитится.

## Проверка после сборки

```bash
make generate
make lint
make test
# Только с отдельной тестовой БД, явно заданным DATABASE_URL:
make test-integration DATABASE_URL='postgres://...'
# Только для ОТДЕЛЬНЫХ PostgreSQL и Redpanda: цель мигрирует именно LAB4_TEST_DATABASE_URL.
LAB4_TEST_DATABASE_URL='postgres://...' LAB4_TEST_BROKER_BROKERS='localhost:19092' \
  make test-lab4-integration
go build ./...

curl -fsS http://localhost:8080/health
curl -fsS http://localhost:8080/ready
grpcurl -plaintext localhost:9091 list
grpcurl -plaintext localhost:9091 grpc.health.v1.Health/Check
```

`grpcurl` ставится отдельно. Для `GetTrip` укажите UUID реально созданной поездки:

```bash
TRIP_ID='<uuid-поездки>'
grpcurl -plaintext -d "{\"trip_id\":\"$TRIP_ID\"}" localhost:9091 tripgo.trip.v1.TripService/GetTrip
# Оставьте поток открытым и добавьте позицию через HTTP/gRPC в другом терминале:
grpcurl -plaintext -d "{\"trip_id\":\"$TRIP_ID\"}" localhost:9091 tripgo.trip.v1.TripService/WatchTripPositions
```

Сравните ответ gRPC и HTTP для одной поездки. Завершите поездку HTTP или gRPC, проверьте событие командой `rpk topic consume trip.events.v1 --num 1 --brokers "$BROKER_BROKERS"`. В Redpanda Console по URL от `tripgoctl connect` вручную отправьте в `trip.commands.v1` сначала валидную команду с ключом, равным `driver_id`, затем её же с тем же `command_id`, потом битую. Проверьте ровно одну новую поездку, запись битой команды в `trip.commands.v1.dlq`, продвижение группы `rpk group describe trip-service --brokers "$BROKER_BROKERS"`. Готовые варианты `rpk` для текущего окружения показывает `tripgoctl connect`. Сравнение HTTP/gRPC и событие завершения здесь приведены как **план проверки**, а не как доказательство ручного запуска. Отдельно проверены валидная, повторная и невалидная команда на одноразовых PostgreSQL/Redpanda: одна поездка, одна inbox-запись, одно сообщение DLQ и нулевой lag; [снимок Console](<docs/evidence/lab4-dlq.png>) зафиксировал заголовки `dlq.reason`, `dlq.error` и исходный offset.

В тестах ЛР4 проверены успех и коды ошибок пяти unary gRPC-методов, proto↔домен (в том числе `nil` и нулевое время), прежние тесты usecase после замены Push-гейтвея, ключ/заголовки/тело события, валидная команда, повторный `command_id`, DLQ и продолжение обработки после битого сообщения. Для бонусов есть тесты multicast-подписки, завершения и переполнения потока, а также W3C-контекста в gRPC Push, producer и consumer. Интеграционный тест `internal/integration/lab4/broker_postgres_integration_test.go` отправляет команду в реальный топик и проверяет PostgreSQL, повторную доставку, DLQ и ручной коммит offset. Он запускается только при указании **изолированных** `LAB4_TEST_DATABASE_URL` и `LAB4_TEST_BROKER_BROKERS`; `make test-lab4-integration` сначала мигрирует именно эту тестовую БД до `00005`, а прямой `go test` без этих переменных пропускает сценарий. Выполнять его против общей базы курса нельзя. Локально он пройден на временных PostgreSQL 16 и Redpanda 24.3.8, в том числе с `-race`; временные ресурсы удалены.
