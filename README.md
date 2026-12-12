# ВышМаркет

Микросервисная система интернет-магазина с асинхронной оплатой заказов и гарантиями отказоустойчивости. Написана на **C# (.NET 10, ASP.NET Core Minimal API)**, в качестве хранилищ используются отдельные инстансы **PostgreSQL**, в качестве брокера сообщений — **RabbitMQ**. Разворачивается одной командой через Docker Compose.

---

## Архитектура и разделение ответственности

Система состоит из трёх сервисов, двух изолированных БД и брокера сообщений:

1. **API Gateway (`src/VyshMarket.Gateway`, порт `8080`)**
   Единственная точка входа. Отвечает только за маршрутизацию HTTP-запросов в `Orders Service` и `Payments Service`, проброс `X-User-Id`, обработку недоступности upstream-сервисов (`503`/`504`), а также отдаёт веб-интерфейс (`/`), Swagger UI (`/swagger`), OpenAPI-спецификацию (`/openapi.json`) и `/health`.
2. **Orders Service (`src/VyshMarket.Orders`, порт `8081`, БД `orders_db`)**
   Отвечает за создание заказа, просмотр списка заказов пользователя и просмотр статуса отдельного заказа (`NEW`, `FINISHED`, `CANCELLED`). При создании заказа асинхронно инициирует оплату через **Transactional Outbox** и слушает очередь результатов оплаты.
3. **Payments Service (`src/VyshMarket.Payments`, порт `8082`, БД `payments_db`)**
   Отвечает за создание счёта (не более одного на `user_id`), пополнение счёта, просмотр баланса и асинхронное списание денег по заказам с помощью **Transactional Inbox + Transactional Outbox** и **Compare-and-Swap (CAS)**.
4. **RabbitMQ (`5672`, веб-консоль `15672`)**
   Обеспечивает асинхронный транспорт между сервисами через две durable-очереди: `payment.requested` и `payment.results`.

---

## Сценарий взаимодействия (создание и автооплата заказа)

Все пользовательские сценарии (создание счёта, пополнение, просмотр баланса, список и статус заказов) синхронные, кроме создания заказа, которое запускает асинхронную оплату:

```mermaid
sequenceDiagram
    participant U as Пользователь
    participant G as API Gateway
    participant O as Orders Service + orders_db
    participant Q as RabbitMQ
    participant P as Payments Service + payments_db

    U->>G: POST /api/orders (X-User-Id, amount, description)
    G->>O: POST /orders
    Note over O: Одна ACID-транзакция:<br/>1) INSERT orders (status=NEW)<br/>2) INSERT outbox_messages (Outbox ч.1)
    O-->>G: 202 Accepted (Order status=NEW)
    G-->>U: 202 Accepted

    Note over O: OutboxPublisher (Outbox ч.2):<br/>SELECT ... FOR UPDATE SKIP LOCKED
    O->>Q: Publish payment.requested (persistent + confirm)
    Note over O: UPDATE outbox_messages SET processed_at = NOW()

    Q->>P: Deliver payment.requested (autoAck=false)
    Note over P: Inbox ч.1:<br/>INSERT inbox_messages ON CONFLICT DO NOTHING
    P->>Q: BasicAck (только после коммита в БД)

    Note over P: Одна ACID-транзакция (Inbox ч.2 + Outbox ч.1):<br/>1) SELECT inbox ... FOR UPDATE SKIP LOCKED<br/>2) CAS-списание баланса (по version)<br/>3) UPDATE inbox SET processed_at = NOW()<br/>4) INSERT outbox_messages (success / fail)

    Note over P: OutboxPublisher (Outbox ч.2)
    P->>Q: Publish payment.results (persistent + confirm)
    Q->>O: Deliver payment.results (autoAck=false)
    Note over O: Идемпотентный UPDATE orders<br/>SET status = FINISHED/CANCELLED<br/>WHERE id = @id AND status = 'NEW'
    O->>Q: BasicAck
```

---

## Паттерны обеспечения отказоустойчивости

### 1. Transactional Outbox (`Orders Service` и `Payments Service`)
- **Проблема (Dual-Write):** если сохранить заказ в БД и отдельно отправить сообщение в брокер, падение сервиса между этими шагами приведёт к тому, что заказ навсегда останется в статусе `NEW`, а оплата так и не запустится.
- **Решение:**
  - В `Orders Service` запись заказа и задача `order.payment_requested` пишутся в `orders` и `outbox_messages` в рамках **одной SQL-транзакции**.
  - Аналогично в `Payments Service` списание средств, пометка входящей задачи обработанной и запись события результата в `outbox_messages` выполняются **в одной SQL-транзакции**.
  - Фоновый воркер `OutboxPublisher` вычитывает пачки неотправленных сообщений через `FOR UPDATE SKIP LOCKED`, публикует их в RabbitMQ с `Persistent = true` и **Publisher Confirms** (`ConfirmSelect` + `WaitForConfirmsOrDie`), и только после подтверждения брокера проставляет `processed_at = NOW()`.

### 2. Гарантия доставки At-Least-Once в RabbitMQ
- Обе очереди (`payment.requested` и `payment.results`) объявлены с `durable: true`, сообщения публикуются с `Persistent = true` — сообщения переживают перезапуск брокера.
- Консьюмеры работают с `autoAck: false` и ограниченным `BasicQos(prefetchCount: 10)`.
- `BasicAck` отправляется **строго после коммита в БД**. При ошибке БД вызывается `BasicNack(..., requeue: true)`. Если консьюмер упал до `BasicAck`, RabbitMQ автоматически передоставит сообщение.

### 3. Transactional Inbox + Effectively Exactly-Once при списании денег (`Payments Service`)
- Поскольку брокер гарантирует **at-least-once**, событие `payment.requested` может прийти дважды (например, после сетевого сбоя или рестарта консьюмера до `BasicAck`).
- В `payments_db` таблица `inbox_messages` имеет ограничения `message_id PRIMARY KEY` и `order_id UNIQUE`.
- Консьюмер `PaymentRequestConsumer` сохраняет входящее событие запросом `INSERT INTO inbox_messages (...) ON CONFLICT DO NOTHING` — любой дубликат по `order_id` отбрасывается на уровне БД.
- Фоновый `InboxProcessor` забирает необработанную задачу (`WHERE processed_at IS NULL FOR UPDATE SKIP LOCKED`), выполняет списание, помечает `processed_at = NOW()` и кладёт результат в `outbox_messages` **в одной транзакции**.
- **Итог:** даже при многократной доставке одного и того же события деньги за заказ списываются **строго не более одного раза** (семантика **effectively exactly-once**).

### 4. Параллельные операции по балансу — Compare-and-Swap (CAS)
- В таблице `accounts` у каждого счёта есть счётчик `version BIGINT` и ограничение `CHECK (balance >= 0)`.
- И пополнение (`TopUpAccountAsync`), и списание (`TryDebitWithCasAsync`) выполняются через оптимистическую блокировку (**CAS**):
  ```sql
  UPDATE accounts
  SET balance = @newBalance, version = version + 1, updated_at = NOW()
  WHERE user_id = @userId AND version = @expectedVersion AND balance >= @amount;
  ```
- Если параллельный запрос успел изменить баланс и увеличить `version`, запрос обновит `0` строк — код перечитывает актуальный `(balance, version)` и повторяет попытку. Потеря обновлений (lost update) и уход баланса в минус исключены.

### 5. Идемпотентное обновление статуса заказа (`Orders Service`)
- `PaymentResultConsumer` обновляет заказ условием `WHERE id = @orderId AND status = 'NEW'`.
- Повторная доставка результата оплаты для уже завершённого (`FINISHED`) или отменённого (`CANCELLED`) заказа безопасно игнорируется, поэтому отдельный Inbox в `Orders Service` не требуется.

### Что происходит при сбоях

| Сценарий сбоя | Поведение системы |
|---|---|
| Падение RabbitMQ в момент создания заказа | Заказ и задача в `orders.outbox_messages` сохраняются в БД. Как только RabbitMQ поднимется, `OutboxPublisher` доставит событие автоматически. |
| Падение `Payments Service` после сохранения в Inbox, но до списания | Задача остаётся в `inbox_messages` с `processed_at IS NULL`. После рестарта `InboxProcessor` подхватит и обработает её. |
| Повторная доставка `payment.requested` брокером | `INSERT ... ON CONFLICT DO NOTHING` по `UNIQUE(order_id)` отбрасывает дубликат; повторного списания не происходит. |
| Параллельные пополнения и несколько заказов одного пользователя | CAS по `version` сериализует изменения без потери обновлений; при нехватке средств лишние заказы получают `CANCELLED`. |
| Падение `Orders Service` или `Payments Service` при HTTP-запросе | `API Gateway` возвращает аккуратный `503 Service Unavailable` / `504 Gateway Timeout` с указанием недоступного сервиса. |

---

## API Эндпоинты (через Gateway `http://localhost:8080`)

Во всех запросах передаётся идентификатор пользователя в заголовке `X-User-Id` (также поддерживается fallback через `userId` в теле JSON или query-параметре).

| Метод и путь | Сервис | Описание |
|---|---|---|
| `POST /api/accounts` | Payments | Создать счёт для `X-User-Id` (`201 Created` или `409 Conflict`) |
| `POST /api/accounts/top-up` | Payments | Пополнить счёт на `{ "amount": 300 }` (`200 OK` или `404 Not Found`) |
| `GET /api/accounts/balance` | Payments | Получить текущий баланс и `version` (`200 OK` или `404 Not Found`) |
| `POST /api/orders` | Orders | Создать заказ `{ "amount": 120, "description": "..." }` (`202 Accepted`, статус `NEW`) |
| `GET /api/orders` | Orders | Список всех заказов пользователя |
| `GET /api/orders/{orderId}` | Orders | Статус конкретного заказа (`NEW` / `FINISHED` / `CANCELLED`) |
| `GET /health` | Gateway | Проверка доступности `orders-service` и `payments-service` |

---

## Как запустить

### Через Docker Compose

```bash
docker compose up --build
```

После запуска доступны:
- `http://localhost:8080/` — веб-интерфейс «ВышМаркет» (создание счёта, пополнение, быстрый заказ и просмотр статусов);
- `http://localhost:8080/swagger` — Swagger UI со всеми эндпоинтами;
- `http://localhost:8080/health` — статус сервисов;
- `http://localhost:15672/` — RabbitMQ Management UI (логин/пароль: `guest` / `guest`).

Postman-коллекция со всеми сценариями (успешная оплата, дубликат счёта, нехватка средств, заказ без счёта) лежит в [`docs/VyshMarket.postman_collection.json`](docs/VyshMarket.postman_collection.json).

### Запуск юнит-тестов

Тесты проверяют уникальность счёта, дедупликацию дубликатов (`effectively exactly-once`), сценарии отказа (`Account not found`, `Insufficient funds`) и стресс-тест на 100 параллельных операций пополнения/списания через CAS:

```bash
dotnet test VyshMarket.sln
```
