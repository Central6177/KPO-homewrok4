# ВышМаркет

Учебный микросервисный маркетплейс с асинхронной оплатой заказов. Написан на C# (.NET 10, ASP.NET Core Minimal API), базы данных — PostgreSQL, брокер сообщений — RabbitMQ. Всё поднимается через Docker Compose.

## Как устроена архитектура

Систему разделил на три независимых сервиса, у каждого сервиса с состоянием своя база данных:

1. **API Gateway (`src/VyshMarket.Gateway`, порт `8080`)**
   Единственная точка входа. Сам никакой бизнес-логики не держит — просто маршрутизирует запросы в `Orders Service` и `Payments Service`, пробрасывает заголовок `X-User-Id` и возвращает `503`/`504`, если какой-то из сервисов сейчас недоступен. Дополнительно отдаёт простую веб-страничку на `/`, Swagger UI на `/swagger` и `/health`.

2. **Orders Service (`src/VyshMarket.Orders`, порт `8081`, БД `orders_db`)**
   Отвечает за создание заказов, список заказов пользователя и просмотр статуса конкретного заказа (`NEW`, `FINISHED`, `CANCELLED`). При создании заказа сразу сохраняет его в статусе `NEW` и асинхронно запускает оплату через RabbitMQ.

3. **Payments Service (`src/VyshMarket.Payments`, порт `8082`, БД `payments_db`)**
   Отвечает за счета пользователей (у одного `user_id` может быть не больше одного счёта), пополнение, просмотр баланса и списание денег по событиям из очереди.

4. **RabbitMQ (порт `5672`, веб-панель `15672`)**
   Связывает `Orders` и `Payments` через две очереди: `payment.requested` (запрос на списание) и `payment.results` (результат оплаты).

## Сценарий создания и оплаты заказа

Все операции кроме создания заказа синхронные. Создание заказа работает асинхронно по такой цепочке:

```mermaid
sequenceDiagram
    participant U as Пользователь
    participant G as API Gateway
    participant O as Orders Service
    participant Q as RabbitMQ
    participant P as Payments Service

    U->>G: POST /api/orders (X-User-Id, amount, description)
    G->>O: POST /orders
    Note over O: Одна транзакция в orders_db:<br/>заказ (NEW) + задача в outbox_messages
    O-->>G: 202 Accepted (status: NEW)
    G-->>U: 202 Accepted

    Note over O: OutboxPublisher забирает задачу (SKIP LOCKED)
    O->>Q: payment.requested (persistent + confirm)
    Q->>P: Доставка payment.requested (autoAck: false)
    Note over P: Сохранение в inbox_messages<br/>(ON CONFLICT DO NOTHING)
    P->>Q: BasicAck (только после записи в БД)

    Note over P: Одна транзакция в payments_db:<br/>CAS-списание + отметка inbox + запись результата в outbox
    P->>Q: payment.results (persistent + confirm)
    Q->>O: Доставка payment.results (autoAck: false)
    Note over O: UPDATE orders SET status = FINISHED/CANCELLED<br/>WHERE id = @id AND status = 'NEW'
    O->>Q: BasicAck
```

Если счёта у пользователя нет или на балансе не хватает денег, `Payments Service` отправляет событие неуспешной оплаты с причиной (`Account not found` или `Insufficient funds`), и заказ переходит в `CANCELLED`. Если списание прошло успешно — заказ становится `FINISHED`.

## Как обеспечивается отказоустойчивость

Главная сложность в такой схеме — брокер может доставить одно и то же сообщение дважды, сервисы могут перезапуститься в любой момент, а по одному счёту могут одновременно идти пополнения и оплаты. Чтобы учёт денег не ломался, использовал следующие механизмы:

### Transactional Outbox (в `Orders Service` и `Payments Service`)
Если сначала записать заказ в БД, а потом отдельным вызовом отправить сообщение в RabbitMQ, при падении между этими шагами заказ навсегда зависнет в `NEW`. Поэтому:
- В `Orders Service` заказ и задача `order.payment_requested` пишутся в `orders` и `outbox_messages` **в рамках одной SQL-транзакции**.
- В `Payments Service` списание, закрытие входящей задачи и запись события результата в `outbox_messages` тоже идут **в одной транзакции**.
- Фоновый `OutboxPublisher` вычитывает неотправленные записи пачками через `FOR UPDATE SKIP LOCKED`, отправляет их в RabbitMQ с `Persistent = true` и **Publisher Confirms** (`ConfirmSelect` + `WaitForConfirmsOrDie`), и только после подтверждения от брокера проставляет `processed_at`.

### Доставка At-Least-Once в RabbitMQ
- Обе очереди (`payment.requested`, `payment.results`) созданы с `durable: true`, а сообщения — `Persistent = true`, чтобы пережить рестарт брокера.
- Консьюмеры работают с `autoAck: false` и `BasicQos(prefetchCount: 10)`.
- `BasicAck` отправляется **только после успешного коммита в БД**. При ошибке делается `BasicNack(..., requeue: true)`. Если сервис упадёт до подтверждения, RabbitMQ передоставит сообщение.

### Transactional Inbox и Effectively Exactly-Once (в `Payments Service`)
Из-за `at-least-once` событие на оплату одного заказа может прийти повторно. Чтобы деньги списались строго не больше одного раза:
- В таблице `inbox_messages` стоят ограничения `message_id PRIMARY KEY` и `order_id UNIQUE`.
- Консьюмер кладёт входящее сообщение через `INSERT ... ON CONFLICT DO NOTHING` — повторная доставка по тому же `order_id` просто игнорируется.
- Воркер `InboxProcessor` в одной транзакции забирает необработанную строку (`WHERE processed_at IS NULL FOR UPDATE SKIP LOCKED`), списывает деньги, ставит `processed_at = NOW()` и добавляет событие результата в `outbox_messages`.

### Параллельные операции по балансу (Compare-and-Swap)
У каждого счёта в таблице `accounts` есть поле `version` и ограничение `CHECK (balance >= 0)`. И пополнение, и списание используют оптимистическую блокировку (CAS):

```sql
UPDATE accounts
SET balance = @newBalance, version = version + 1, updated_at = NOW()
WHERE user_id = @userId AND version = @expectedVersion AND balance >= @amount;
```

Если параллельный запрос успел обновить баланс и увеличить `version`, `UPDATE` затронет 0 строк — код перечитывает свежие `(balance, version)` и повторяет попытку. Потеря обновлений и уход в минус исключены.

### Идемпотентное обновление статуса заказа (в `Orders Service`)
`PaymentResultConsumer` обновляет заказ условием `WHERE id = @orderId AND status = 'NEW'`. Повторное сообщение о результате оплаты для уже закрытого заказа ничего не сломает, поэтому отдельный Inbox в `Orders Service` не нужен.

### Поведение при сбоях

| Что произошло | Как реагирует система |
|---|---|
| Упал RabbitMQ в момент создания заказа | Заказ и запись в `orders.outbox_messages` сохраняются в БД. Когда брокер поднимется, `OutboxPublisher` сам дошлёт сообщение. |
| Упал `Payments Service` после записи в Inbox, но до списания | Задача остаётся в `inbox_messages` с `processed_at IS NULL`. После рестарта `InboxProcessor` её дообработает. |
| Брокер прислал дубликат `payment.requested` | `ON CONFLICT DO NOTHING` по `UNIQUE(order_id)` отсекает дубликат, повторного списания нет. |
| Одновременные пополнения и несколько заказов одного пользователя | CAS по `version` корректно сериализует изменения без потери сумм. |
| Упал `Orders` или `Payments` при HTTP-запросе | Gateway возвращает `503 Service Unavailable` или `504 Gateway Timeout` с именем недоступного сервиса. |

## Основные эндпоинты (через Gateway `http://localhost:8080`)

Во всех запросах передаётся `X-User-Id` (также поддерживается `userId` в теле или query-параметре):

- `POST /api/accounts` — создать счёт (`201 Created`, повторно — `409 Conflict`)
- `POST /api/accounts/top-up` — пополнить счёт (`{ "amount": 300 }`)
- `GET /api/accounts/balance` — посмотреть баланс и текущую `version`
- `POST /api/orders` — создать заказ (`{ "amount": 120, "description": "..." }`, отвечает `202 Accepted` со статусом `NEW`)
- `GET /api/orders` — список заказов пользователя
- `GET /api/orders/{orderId}` — статус конкретного заказа
- `GET /health` — проверка состояния Gateway и обоих сервисов

## Как запустить

### Через Docker Compose

```bash
docker compose up --build
```

После запуска доступны:
- `http://localhost:8080/` — веб-интерфейс (создание счёта, пополнение, заказы и статусы);
- `http://localhost:8080/swagger` — Swagger UI со всеми методами;
- `http://localhost:8080/health` — статус сервисов;
- `http://localhost:15672/` — панель RabbitMQ (`guest` / `guest`).

Готовая Postman-коллекция со всеми сценариями лежит в `docs/VyshMarket.postman_collection.json` (при запуске через Collection Runner лучше поставить задержку ~500 мс, чтобы асинхронная оплата успела завершиться между созданием заказа и проверкой его статуса).

Остановить контейнеры:
```bash
docker compose down
```
*(или `docker compose down -v`, чтобы заодно очистить данные БД).*

### Юнит-тесты

Тесты проверяют уникальность счёта, дедупликацию дубликатов (`effectively exactly-once`), кейсы с отсутствием счёта / нехваткой средств и параллельную нагрузку на CAS (100 одновременных операций):

```bash
dotnet test VyshMarket.sln
```
