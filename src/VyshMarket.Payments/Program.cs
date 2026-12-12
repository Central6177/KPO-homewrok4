using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;
using Npgsql;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using VyshMarket.Payments;

var builder = WebApplication.CreateBuilder(args);

var connectionString = Environment.GetEnvironmentVariable("DATABASE_URL")
    ?? "Host=localhost;Port=5434;Database=payments_db;Username=postgres;Password=postgres";

var rabbitHost = Environment.GetEnvironmentVariable("RABBITMQ_HOST") ?? "localhost";
var rabbitPort = int.TryParse(Environment.GetEnvironmentVariable("RABBITMQ_PORT"), out var p) ? p : 5672;
var rabbitUser = Environment.GetEnvironmentVariable("RABBITMQ_USER") ?? "guest";
var rabbitPass = Environment.GetEnvironmentVariable("RABBITMQ_PASS") ?? "guest";

builder.Services.AddSingleton(NpgsqlDataSource.Create(connectionString));
builder.Services.AddSingleton<PaymentsRepository>();
builder.Services.AddSingleton<IConnectionFactory>(_ => new ConnectionFactory
{
    HostName = rabbitHost,
    Port = rabbitPort,
    UserName = rabbitUser,
    Password = rabbitPass,
    AutomaticRecoveryEnabled = true
});

builder.Services.AddHostedService<PaymentRequestConsumer>();
builder.Services.AddHostedService<InboxProcessor>();
builder.Services.AddHostedService<OutboxPublisher>();

var app = builder.Build();
await app.Services.GetRequiredService<PaymentsRepository>().InitializeSchemaAsync(app.Lifetime.ApplicationStopping);

static string? ResolveUserId(HttpRequest req, string? bodyUserId = null) =>
    req.Headers["X-User-Id"].FirstOrDefault()?.Trim() is { Length: > 0 } h ? h :
    req.Query["userId"].FirstOrDefault()?.Trim() is { Length: > 0 } q ? q :
    string.IsNullOrWhiteSpace(bodyUserId) ? null : bodyUserId.Trim();

app.MapGet("/health", async (PaymentsRepository r, CancellationToken ct) =>
    await r.PingAsync(ct)
        ? Results.Ok(new { service = "payments-service", status = "ok", db = "up" })
        : Results.Json(new { service = "payments-service", status = "degraded", db = "down" }, statusCode: 503));

app.MapPost("/accounts", async (HttpRequest req, PaymentsRepository r, CancellationToken ct) =>
{
    CreateAccountRequest? body = null;
    if (req.ContentLength is > 0)
    {
        try { body = await req.ReadFromJsonAsync<CreateAccountRequest>(ct); }
        catch { return Results.BadRequest(new { error = "Invalid JSON payload." }); }
    }

    var userId = ResolveUserId(req, body?.UserId);
    if (string.IsNullOrWhiteSpace(userId))
        return Results.BadRequest(new { error = "user_id is required (pass X-User-Id header or userId in body)." });

    var created = await r.CreateAccountAsync(userId, ct);
    return created is null
        ? Results.Conflict(new { error = $"Account already exists for user '{userId}'." })
        : Results.Created($"/accounts/balance?userId={Uri.EscapeDataString(userId)}", created);
});

app.MapPost("/accounts/top-up", async (HttpRequest req, TopUpRequest body, PaymentsRepository r, CancellationToken ct) =>
{
    var userId = ResolveUserId(req, body.UserId);
    if (string.IsNullOrWhiteSpace(userId))
        return Results.BadRequest(new { error = "user_id is required (pass X-User-Id header or userId in body)." });
    if (body.Amount <= 0)
        return Results.BadRequest(new { error = "amount must be greater than 0." });

    var account = await r.TopUpAccountAsync(userId, body.Amount, ct);
    return account is null
        ? Results.NotFound(new { error = $"Account not found for user '{userId}'." })
        : Results.Ok(account);
});

app.MapGet("/accounts/balance", async (HttpRequest req, PaymentsRepository r, CancellationToken ct) =>
{
    var userId = ResolveUserId(req);
    if (string.IsNullOrWhiteSpace(userId))
        return Results.BadRequest(new { error = "user_id is required (pass X-User-Id header or userId query param)." });

    var account = await r.GetAccountAsync(userId, ct);
    return account is null
        ? Results.NotFound(new { error = $"Account not found for user '{userId}'." })
        : Results.Ok(account);
});

app.Run();

namespace VyshMarket.Payments
{
    public sealed record Account(string UserId, decimal Balance, long Version, DateTimeOffset CreatedAt, DateTimeOffset UpdatedAt);
    public sealed record CreateAccountRequest(string? UserId);
    public sealed record TopUpRequest(string? UserId, decimal Amount);
    public sealed record PaymentRequestedEvent(Guid MessageId, Guid OrderId, string UserId, decimal Amount, DateTimeOffset OccurredAt);
    public sealed record PaymentResultEvent(Guid MessageId, Guid OrderId, string UserId, bool Success, string? Reason, DateTimeOffset OccurredAt);
    public sealed record OutboxMessage(Guid Id, string EventType, string Payload);

    public sealed class PaymentsRepository(NpgsqlDataSource dataSource, ILogger<PaymentsRepository> logger)
    {
        private const int MaxCasRetries = 25;
        private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

        public async Task InitializeSchemaAsync(CancellationToken ct)
        {
            const string sql = @"
                CREATE TABLE IF NOT EXISTS accounts (
                    user_id TEXT PRIMARY KEY,
                    balance NUMERIC(18, 2) NOT NULL DEFAULT 0 CHECK (balance >= 0),
                    version BIGINT NOT NULL DEFAULT 0,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );

                CREATE TABLE IF NOT EXISTS inbox_messages (
                    message_id UUID PRIMARY KEY,
                    order_id UUID NOT NULL UNIQUE,
                    user_id TEXT NOT NULL,
                    amount NUMERIC(18, 2) NOT NULL CHECK (amount > 0),
                    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    processed_at TIMESTAMPTZ NULL,
                    result_status TEXT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_payments_inbox_pending
                    ON inbox_messages (received_at) WHERE processed_at IS NULL;

                CREATE TABLE IF NOT EXISTS outbox_messages (
                    id UUID PRIMARY KEY,
                    event_type TEXT NOT NULL,
                    payload JSONB NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    processed_at TIMESTAMPTZ NULL,
                    attempts INT NOT NULL DEFAULT 0,
                    last_error TEXT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_payments_outbox_pending
                    ON outbox_messages (created_at) WHERE processed_at IS NULL;
                ";

            for (var attempt = 1; attempt <= 20; attempt++)
            {
                try
                {
                    await using var cmd = dataSource.CreateCommand(sql);
                    await cmd.ExecuteNonQueryAsync(ct);
                    logger.LogInformation("Payments database schema initialized.");
                    return;
                }
                catch (Exception ex) when (attempt < 20 && !ct.IsCancellationRequested)
                {
                    logger.LogWarning(ex, "Waiting for Payments database (attempt {Attempt}/20)...", attempt);
                    await Task.Delay(TimeSpan.FromSeconds(1.5), ct);
                }
            }
        }

        public async Task<Account?> CreateAccountAsync(string userId, CancellationToken ct)
        {
            var now = DateTimeOffset.UtcNow;
            await using var cmd = dataSource.CreateCommand(@"
                INSERT INTO accounts (user_id, balance, version, created_at, updated_at)
                VALUES (@userId, 0, 0, @now, @now)
                ON CONFLICT (user_id) DO NOTHING
                RETURNING user_id, balance, version, created_at, updated_at;
                ");
            cmd.Parameters.AddWithValue("userId", userId);
            cmd.Parameters.AddWithValue("now", now);
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            return await reader.ReadAsync(ct) ? ReadAccount(reader) : null;
        }

        public async Task<Account?> GetAccountAsync(string userId, CancellationToken ct)
        {
            await using var cmd = dataSource.CreateCommand(
                "SELECT user_id, balance, version, created_at, updated_at FROM accounts WHERE user_id = @userId;");
            cmd.Parameters.AddWithValue("userId", userId);
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            return await reader.ReadAsync(ct) ? ReadAccount(reader) : null;
        }

        public async Task<Account?> TopUpAccountAsync(string userId, decimal amount, CancellationToken ct)
        {
            for (var attempt = 0; attempt < MaxCasRetries; attempt++)
            {
                var current = await GetAccountAsync(userId, ct);
                if (current is null) return null;

                await using var cmd = dataSource.CreateCommand(@"
                    UPDATE accounts
                    SET balance = @newBalance, version = version + 1, updated_at = NOW()
                    WHERE user_id = @userId AND version = @expectedVersion
                    RETURNING user_id, balance, version, created_at, updated_at;
                    ");
                cmd.Parameters.AddWithValue("newBalance", current.Balance + amount);
                cmd.Parameters.AddWithValue("userId", userId);
                cmd.Parameters.AddWithValue("expectedVersion", current.Version);

                await using var reader = await cmd.ExecuteReaderAsync(ct);
                if (await reader.ReadAsync(ct)) return ReadAccount(reader);
            }

            throw new InvalidOperationException($"CAS retry limit exceeded while topping up account '{userId}'.");
        }

        public async Task<bool> SaveInboxMessageAsync(PaymentRequestedEvent evt, CancellationToken ct)
        {
            await using var cmd = dataSource.CreateCommand(@"
                INSERT INTO inbox_messages (message_id, order_id, user_id, amount, received_at)
                VALUES (@messageId, @orderId, @userId, @amount, NOW())
                ON CONFLICT DO NOTHING;
                ");
            cmd.Parameters.AddWithValue("messageId", evt.MessageId);
            cmd.Parameters.AddWithValue("orderId", evt.OrderId);
            cmd.Parameters.AddWithValue("userId", evt.UserId);
            cmd.Parameters.AddWithValue("amount", evt.Amount);
            return await cmd.ExecuteNonQueryAsync(ct) > 0;
        }

        public async Task<bool> ProcessOneInboxMessageAsync(CancellationToken ct)
        {
            await using var conn = await dataSource.OpenConnectionAsync(ct);
            await using var tx = await conn.BeginTransactionAsync(ct);

            Guid messageId, orderId;
            string userId;
            decimal amount;

            await using (var selectCmd = new NpgsqlCommand(@"
                SELECT message_id, order_id, user_id, amount FROM inbox_messages
                WHERE processed_at IS NULL ORDER BY received_at LIMIT 1 FOR UPDATE SKIP LOCKED;
                ", conn, tx))
            await using (var reader = await selectCmd.ExecuteReaderAsync(ct))
            {
                if (!await reader.ReadAsync(ct)) { await tx.RollbackAsync(ct); return false; }
                messageId = reader.GetGuid(0);
                orderId = reader.GetGuid(1);
                userId = reader.GetString(2);
                amount = reader.GetDecimal(3);
            }

            var (success, reason) = await TryDebitWithCasAsync(conn, tx, userId, amount, ct);
            var resultEvent = new PaymentResultEvent(Guid.NewGuid(), orderId, userId, success, reason, DateTimeOffset.UtcNow);
            var payloadJson = JsonSerializer.Serialize(resultEvent, JsonOptions);

            await using (var markCmd = new NpgsqlCommand(
                "UPDATE inbox_messages SET processed_at = NOW(), result_status = @status WHERE message_id = @id;", conn, tx))
            {
                markCmd.Parameters.AddWithValue("status", success ? "SUCCESS" : "FAILED");
                markCmd.Parameters.AddWithValue("id", messageId);
                await markCmd.ExecuteNonQueryAsync(ct);
            }

            await using (var outboxCmd = new NpgsqlCommand(@"
                INSERT INTO outbox_messages (id, event_type, payload, created_at)
                VALUES (@id, @eventType, @payload::jsonb, NOW());
                ", conn, tx))
            {
                outboxCmd.Parameters.AddWithValue("id", resultEvent.MessageId);
                outboxCmd.Parameters.AddWithValue("eventType", success ? "payment.succeeded" : "payment.failed");
                outboxCmd.Parameters.AddWithValue("payload", payloadJson);
                await outboxCmd.ExecuteNonQueryAsync(ct);
            }

            await tx.CommitAsync(ct);
            return true;
        }

        private static async Task<(bool Success, string? Reason)> TryDebitWithCasAsync(
            NpgsqlConnection conn, NpgsqlTransaction tx, string userId, decimal amount, CancellationToken ct)
        {
            for (var attempt = 0; attempt < MaxCasRetries; attempt++)
            {
                decimal balance;
                long version;

                await using (var selectCmd = new NpgsqlCommand(
                    "SELECT balance, version FROM accounts WHERE user_id = @userId;", conn, tx))
                {
                    selectCmd.Parameters.AddWithValue("userId", userId);
                    await using var reader = await selectCmd.ExecuteReaderAsync(ct);
                    if (!await reader.ReadAsync(ct)) return (false, "Account not found");
                    balance = reader.GetDecimal(0);
                    version = reader.GetInt64(1);
                }

                if (balance < amount) return (false, "Insufficient funds");

                await using var updateCmd = new NpgsqlCommand(@"
                    UPDATE accounts
                    SET balance = @newBalance, version = version + 1, updated_at = NOW()
                    WHERE user_id = @userId AND version = @expectedVersion AND balance >= @amount;
                    ", conn, tx);
                updateCmd.Parameters.AddWithValue("newBalance", balance - amount);
                updateCmd.Parameters.AddWithValue("userId", userId);
                updateCmd.Parameters.AddWithValue("expectedVersion", version);
                updateCmd.Parameters.AddWithValue("amount", amount);

                if (await updateCmd.ExecuteNonQueryAsync(ct) == 1) return (true, null);
            }

            throw new InvalidOperationException($"CAS retry limit exceeded while debiting account '{userId}'.");
        }

        public async Task<int> ProcessOutboxBatchAsync(Action<OutboxMessage> publishAction, int batchSize, CancellationToken ct)
        {
            await using var conn = await dataSource.OpenConnectionAsync(ct);
            await using var tx = await conn.BeginTransactionAsync(ct);

            var batch = new List<OutboxMessage>();
            await using (var selectCmd = new NpgsqlCommand(@"
                SELECT id, event_type, payload::text FROM outbox_messages
                WHERE processed_at IS NULL ORDER BY created_at LIMIT @limit FOR UPDATE SKIP LOCKED;
                ", conn, tx))
            {
                selectCmd.Parameters.AddWithValue("limit", batchSize);
                await using var reader = await selectCmd.ExecuteReaderAsync(ct);
                while (await reader.ReadAsync(ct))
                    batch.Add(new OutboxMessage(reader.GetGuid(0), reader.GetString(1), reader.GetString(2)));
            }

            if (batch.Count == 0) { await tx.RollbackAsync(ct); return 0; }

            var published = 0;
            foreach (var msg in batch)
            {
                try
                {
                    publishAction(msg);
                    await using var markCmd = new NpgsqlCommand(
                        "UPDATE outbox_messages SET processed_at = NOW(), attempts = attempts + 1, last_error = NULL WHERE id = @id;", conn, tx);
                    markCmd.Parameters.AddWithValue("id", msg.Id);
                    await markCmd.ExecuteNonQueryAsync(ct);
                    published++;
                }
                catch (Exception ex)
                {
                    logger.LogWarning(ex, "Failed to publish payments outbox message {MessageId}; will retry.", msg.Id);
                    await using var failCmd = new NpgsqlCommand(
                        "UPDATE outbox_messages SET attempts = attempts + 1, last_error = @err WHERE id = @id;", conn, tx);
                    failCmd.Parameters.AddWithValue("id", msg.Id);
                    failCmd.Parameters.AddWithValue("err", ex.Message);
                    await failCmd.ExecuteNonQueryAsync(ct);
                }
            }

            await tx.CommitAsync(ct);
            return published;
        }

        public async Task<bool> PingAsync(CancellationToken ct)
        {
            try { await using var cmd = dataSource.CreateCommand("SELECT 1;"); await cmd.ExecuteScalarAsync(ct); return true; }
            catch { return false; }
        }

        private static Account ReadAccount(NpgsqlDataReader r) => new(
            r.GetString(0), r.GetDecimal(1), r.GetInt64(2),
            r.GetFieldValue<DateTimeOffset>(3), r.GetFieldValue<DateTimeOffset>(4));
    }

    public sealed class PaymentRequestConsumer(PaymentsRepository repository, IConnectionFactory connectionFactory, ILogger<PaymentRequestConsumer> logger) : BackgroundService
    {
        public const string PaymentRequestedQueue = "payment.requested";
        private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    using var connection = connectionFactory.CreateConnection();
                    using var channel = connection.CreateModel();
                    channel.QueueDeclare(PaymentRequestedQueue, durable: true, exclusive: false, autoDelete: false, arguments: null);
                    channel.BasicQos(0, 10, false);

                    var consumer = new EventingBasicConsumer(channel);
                    var channelLock = new object();
                    consumer.Received += (_, ea) => _ = HandleAsync(channel, channelLock, ea, stoppingToken);
                    channel.BasicConsume(PaymentRequestedQueue, autoAck: false, consumer);
                    logger.LogInformation("Payments PaymentRequestConsumer listening on {Queue}.", PaymentRequestedQueue);

                    while (!stoppingToken.IsCancellationRequested && connection.IsOpen && channel.IsOpen)
                        await Task.Delay(1000, stoppingToken);
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { break; }
                catch (Exception ex)
                {
                    logger.LogWarning(ex, "Payments PaymentRequestConsumer disconnected; retrying in 2s...");
                    await Task.Delay(2000, stoppingToken);
                }
            }
        }

        private async Task HandleAsync(IModel channel, object channelLock, BasicDeliverEventArgs ea, CancellationToken ct)
        {
            try
            {
                var evt = JsonSerializer.Deserialize<PaymentRequestedEvent>(Encoding.UTF8.GetString(ea.Body.ToArray()), JsonOptions);
                if (evt is null)
                {
                    lock (channelLock) channel.BasicReject(ea.DeliveryTag, requeue: false);
                    return;
                }

                await repository.SaveInboxMessageAsync(evt, ct);
                lock (channelLock) channel.BasicAck(ea.DeliveryTag, multiple: false);
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Error persisting inbox message; requeuing.");
                try { lock (channelLock) channel.BasicNack(ea.DeliveryTag, multiple: false, requeue: true); } catch { }
            }
        }
    }

    public sealed class InboxProcessor(PaymentsRepository repository, ILogger<InboxProcessor> logger) : BackgroundService
    {
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    if (!await repository.ProcessOneInboxMessageAsync(stoppingToken))
                        await Task.Delay(200, stoppingToken);
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { break; }
                catch (Exception ex)
                {
                    logger.LogError(ex, "Error processing inbox message; retrying in 1s...");
                    await Task.Delay(1000, stoppingToken);
                }
            }
        }
    }

    public sealed class OutboxPublisher(PaymentsRepository repository, IConnectionFactory connectionFactory, ILogger<OutboxPublisher> logger) : BackgroundService
    {
        public const string PaymentResultsQueue = "payment.results";

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    using var connection = connectionFactory.CreateConnection();
                    using var channel = connection.CreateModel();
                    channel.QueueDeclare(PaymentResultsQueue, durable: true, exclusive: false, autoDelete: false, arguments: null);
                    channel.ConfirmSelect();
                    logger.LogInformation("Payments OutboxPublisher connected to RabbitMQ.");

                    while (!stoppingToken.IsCancellationRequested && connection.IsOpen && channel.IsOpen)
                    {
                        var sent = await repository.ProcessOutboxBatchAsync(msg =>
                        {
                            var props = channel.CreateBasicProperties();
                            props.Persistent = true;
                            props.ContentType = "application/json";
                            props.MessageId = msg.Id.ToString();
                            props.Type = msg.EventType;
                            channel.BasicPublish("", PaymentResultsQueue, false, props, Encoding.UTF8.GetBytes(msg.Payload));
                            channel.WaitForConfirmsOrDie(TimeSpan.FromSeconds(5));
                        }, 20, stoppingToken);

                        if (sent == 0) await Task.Delay(250, stoppingToken);
                    }
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { break; }
                catch (Exception ex)
                {
                    logger.LogWarning(ex, "Payments OutboxPublisher disconnected; retrying in 2s...");
                    await Task.Delay(2000, stoppingToken);
                }
            }
        }
    }

    public sealed class InMemoryPaymentEngine
    {
        private sealed record AccountState(decimal Balance, long Version);
        private readonly ConcurrentDictionary<string, AccountState> _accounts = new();
        private readonly ConcurrentDictionary<Guid, PaymentRequestedEvent> _inbox = new();
        private readonly ConcurrentDictionary<Guid, byte> _processedOrders = new();
        private readonly ConcurrentQueue<PaymentResultEvent> _outbox = new();

        public IReadOnlyCollection<PaymentResultEvent> Outbox => _outbox.ToArray();
        public bool CreateAccount(string userId) => _accounts.TryAdd(userId, new AccountState(0m, 0));
        public (decimal Balance, long Version)? GetAccount(string userId) =>
            _accounts.TryGetValue(userId, out var s) ? (s.Balance, s.Version) : null;

        public bool TopUp(string userId, decimal amount)
        {
            if (amount <= 0) throw new ArgumentOutOfRangeException(nameof(amount));
            while (true)
            {
                if (!_accounts.TryGetValue(userId, out var cur)) return false;
                if (_accounts.TryUpdate(userId, new AccountState(cur.Balance + amount, cur.Version + 1), cur)) return true;
            }
        }

        public bool EnqueueInbox(PaymentRequestedEvent evt) => _inbox.TryAdd(evt.OrderId, evt);

        public PaymentResultEvent? ProcessOrder(Guid orderId)
        {
            if (!_inbox.TryGetValue(orderId, out var evt) || !_processedOrders.TryAdd(orderId, 0)) return null;

            (bool ok, string? reason) outcome;
            while (true)
            {
                if (!_accounts.TryGetValue(evt.UserId, out var cur)) { outcome = (false, "Account not found"); break; }
                if (cur.Balance < evt.Amount) { outcome = (false, "Insufficient funds"); break; }
                if (_accounts.TryUpdate(evt.UserId, new AccountState(cur.Balance - evt.Amount, cur.Version + 1), cur))
                { outcome = (true, null); break; }
            }

            var result = new PaymentResultEvent(Guid.NewGuid(), evt.OrderId, evt.UserId, outcome.ok, outcome.reason, DateTimeOffset.UtcNow);
            _outbox.Enqueue(result);
            return result;
        }
    }
}
