using System.Text;
using System.Text.Json;
using Npgsql;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using VyshMarket.Orders;

var builder = WebApplication.CreateBuilder(args);

var connectionString = Environment.GetEnvironmentVariable("DATABASE_URL")
    ?? "Host=localhost;Port=5433;Database=orders_db;Username=postgres;Password=postgres";

var rabbitHost = Environment.GetEnvironmentVariable("RABBITMQ_HOST") ?? "localhost";
var rabbitPort = int.TryParse(Environment.GetEnvironmentVariable("RABBITMQ_PORT"), out var p) ? p : 5672;
var rabbitUser = Environment.GetEnvironmentVariable("RABBITMQ_USER") ?? "guest";
var rabbitPass = Environment.GetEnvironmentVariable("RABBITMQ_PASS") ?? "guest";

builder.Services.AddSingleton(NpgsqlDataSource.Create(connectionString));
builder.Services.AddSingleton<OrdersRepository>();
builder.Services.AddSingleton<IConnectionFactory>(_ => new ConnectionFactory
{
    HostName = rabbitHost,
    Port = rabbitPort,
    UserName = rabbitUser,
    Password = rabbitPass,
    AutomaticRecoveryEnabled = true
});

builder.Services.AddHostedService<OutboxPublisher>();
builder.Services.AddHostedService<PaymentResultConsumer>();

var app = builder.Build();
await app.Services.GetRequiredService<OrdersRepository>().InitializeSchemaAsync(app.Lifetime.ApplicationStopping);

static string? ResolveUserId(HttpRequest req, string? bodyUserId = null) =>
    req.Headers["X-User-Id"].FirstOrDefault()?.Trim() is { Length: > 0 } h ? h :
    req.Query["userId"].FirstOrDefault()?.Trim() is { Length: > 0 } q ? q :
    string.IsNullOrWhiteSpace(bodyUserId) ? null : bodyUserId.Trim();

app.MapGet("/health", async (OrdersRepository r, CancellationToken ct) =>
    await r.PingAsync(ct)
        ? Results.Ok(new { service = "orders-service", status = "ok", db = "up" })
        : Results.Json(new { service = "orders-service", status = "degraded", db = "down" }, statusCode: 503));

app.MapPost("/orders", async (HttpRequest req, CreateOrderRequest body, OrdersRepository r, CancellationToken ct) =>
{
    var userId = ResolveUserId(req, body.UserId);
    if (string.IsNullOrWhiteSpace(userId))
        return Results.BadRequest(new { error = "user_id is required (pass X-User-Id header or userId in body)." });
    if (body.Amount <= 0)
        return Results.BadRequest(new { error = "amount must be greater than 0." });

    var description = string.IsNullOrWhiteSpace(body.Description) ? "Заказ в ВышМаркет" : body.Description.Trim();
    var order = await r.CreateOrderWithOutboxAsync(userId, body.Amount, description, ct);
    return Results.Accepted($"/orders/{order.Id}", order);
});

app.MapGet("/orders", async (HttpRequest req, OrdersRepository r, CancellationToken ct) =>
{
    var userId = ResolveUserId(req);
    if (string.IsNullOrWhiteSpace(userId))
        return Results.BadRequest(new { error = "user_id is required (pass X-User-Id header or userId query param)." });

    return Results.Ok(await r.GetOrdersByUserAsync(userId, ct));
});

app.MapGet("/orders/{orderId:guid}", async (Guid orderId, HttpRequest req, OrdersRepository r, CancellationToken ct) =>
{
    var order = await r.GetOrderAsync(orderId, ResolveUserId(req), ct);
    return order is null ? Results.NotFound(new { error = "Order not found." }) : Results.Ok(order);
});

app.Run();

namespace VyshMarket.Orders
{
    public static class OrderStatus
    {
        public const string New = "NEW";
        public const string Finished = "FINISHED";
        public const string Cancelled = "CANCELLED";
    }

    public sealed record Order(
        Guid Id,
        string UserId,
        decimal Amount,
        string Description,
        string Status,
        string? FailureReason,
        DateTimeOffset CreatedAt,
        DateTimeOffset UpdatedAt);

    public sealed record CreateOrderRequest(string? UserId, decimal Amount, string Description);

    public sealed record PaymentRequestedEvent(
        Guid MessageId,
        Guid OrderId,
        string UserId,
        decimal Amount,
        DateTimeOffset OccurredAt);

    public sealed record PaymentResultEvent(
        Guid MessageId,
        Guid OrderId,
        string UserId,
        bool Success,
        string? Reason,
        DateTimeOffset OccurredAt);

    public sealed record OutboxMessage(Guid Id, string EventType, string Payload);

    public sealed class OrdersRepository(NpgsqlDataSource dataSource, ILogger<OrdersRepository> logger)
    {
        private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

        public async Task InitializeSchemaAsync(CancellationToken ct)
        {
            const string sql = @"
                CREATE TABLE IF NOT EXISTS orders (
                    id UUID PRIMARY KEY,
                    user_id TEXT NOT NULL,
                    amount NUMERIC(18, 2) NOT NULL CHECK (amount > 0),
                    description TEXT NOT NULL,
                    status TEXT NOT NULL CHECK (status IN ('NEW', 'FINISHED', 'CANCELLED')),
                    failure_reason TEXT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
                );
                CREATE INDEX IF NOT EXISTS idx_orders_user_id ON orders (user_id, created_at DESC);

                CREATE TABLE IF NOT EXISTS outbox_messages (
                    id UUID PRIMARY KEY,
                    event_type TEXT NOT NULL,
                    payload JSONB NOT NULL,
                    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                    processed_at TIMESTAMPTZ NULL,
                    attempts INT NOT NULL DEFAULT 0,
                    last_error TEXT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_orders_outbox_pending
                    ON outbox_messages (created_at) WHERE processed_at IS NULL;
                ";

            for (var attempt = 1; attempt <= 20; attempt++)
            {
                try
                {
                    await using var cmd = dataSource.CreateCommand(sql);
                    await cmd.ExecuteNonQueryAsync(ct);
                    logger.LogInformation("Orders database schema initialized.");
                    return;
                }
                catch (Exception ex) when (attempt < 20 && !ct.IsCancellationRequested)
                {
                    logger.LogWarning(ex, "Waiting for Orders database (attempt {Attempt}/20)...", attempt);
                    await Task.Delay(TimeSpan.FromSeconds(1.5), ct);
                }
            }
        }

        public async Task<Order> CreateOrderWithOutboxAsync(string userId, decimal amount, string description, CancellationToken ct)
        {
            var orderId = Guid.NewGuid();
            var messageId = Guid.NewGuid();
            var now = DateTimeOffset.UtcNow;
            var payloadJson = JsonSerializer.Serialize(
                new PaymentRequestedEvent(messageId, orderId, userId, amount, now), JsonOptions);

            await using var conn = await dataSource.OpenConnectionAsync(ct);
            await using var tx = await conn.BeginTransactionAsync(ct);

            await using (var orderCmd = new NpgsqlCommand(@"
                INSERT INTO orders (id, user_id, amount, description, status, created_at, updated_at)
                VALUES (@id, @userId, @amount, @description, @status, @now, @now);
                ", conn, tx))
            {
                orderCmd.Parameters.AddWithValue("id", orderId);
                orderCmd.Parameters.AddWithValue("userId", userId);
                orderCmd.Parameters.AddWithValue("amount", amount);
                orderCmd.Parameters.AddWithValue("description", description);
                orderCmd.Parameters.AddWithValue("status", OrderStatus.New);
                orderCmd.Parameters.AddWithValue("now", now);
                await orderCmd.ExecuteNonQueryAsync(ct);
            }

            await using (var outboxCmd = new NpgsqlCommand(@"
                INSERT INTO outbox_messages (id, event_type, payload, created_at)
                VALUES (@id, @eventType, @payload::jsonb, @now);
                ", conn, tx))
            {
                outboxCmd.Parameters.AddWithValue("id", messageId);
                outboxCmd.Parameters.AddWithValue("eventType", "order.payment_requested");
                outboxCmd.Parameters.AddWithValue("payload", payloadJson);
                outboxCmd.Parameters.AddWithValue("now", now);
                await outboxCmd.ExecuteNonQueryAsync(ct);
            }

            await tx.CommitAsync(ct);
            return new Order(orderId, userId, amount, description, OrderStatus.New, null, now, now);
        }

        public async Task<IReadOnlyList<Order>> GetOrdersByUserAsync(string userId, CancellationToken ct)
        {
            var orders = new List<Order>();
            await using var cmd = dataSource.CreateCommand(@"
                SELECT id, user_id, amount, description, status, failure_reason, created_at, updated_at
                FROM orders WHERE user_id = @userId ORDER BY created_at DESC;
                ");
            cmd.Parameters.AddWithValue("userId", userId);
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct)) orders.Add(ReadOrder(reader));
            return orders;
        }

        public async Task<Order?> GetOrderAsync(Guid orderId, string? userId, CancellationToken ct)
        {
            var sql = userId is null
                ? "SELECT id, user_id, amount, description, status, failure_reason, created_at, updated_at FROM orders WHERE id = @id;"
                : "SELECT id, user_id, amount, description, status, failure_reason, created_at, updated_at FROM orders WHERE id = @id AND user_id = @userId;";
            await using var cmd = dataSource.CreateCommand(sql);
            cmd.Parameters.AddWithValue("id", orderId);
            if (userId is not null) cmd.Parameters.AddWithValue("userId", userId);
            await using var reader = await cmd.ExecuteReaderAsync(ct);
            return await reader.ReadAsync(ct) ? ReadOrder(reader) : null;
        }

        public async Task<bool> ApplyPaymentResultAsync(Guid orderId, bool success, string? reason, CancellationToken ct)
        {
            await using var cmd = dataSource.CreateCommand(@"
                UPDATE orders
                SET status = @status, failure_reason = @reason, updated_at = NOW()
                WHERE id = @orderId AND status = 'NEW';
                ");
            cmd.Parameters.AddWithValue("status", success ? OrderStatus.Finished : OrderStatus.Cancelled);
            cmd.Parameters.AddWithValue("reason", (object?)reason ?? DBNull.Value);
            cmd.Parameters.AddWithValue("orderId", orderId);
            return await cmd.ExecuteNonQueryAsync(ct) > 0;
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
                    logger.LogWarning(ex, "Failed to publish outbox message {MessageId}; will retry.", msg.Id);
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

        private static Order ReadOrder(NpgsqlDataReader r) => new(
            r.GetGuid(0), r.GetString(1), r.GetDecimal(2), r.GetString(3),
            r.GetString(4), r.IsDBNull(5) ? null : r.GetString(5),
            r.GetFieldValue<DateTimeOffset>(6), r.GetFieldValue<DateTimeOffset>(7));
    }

    public sealed class OutboxPublisher(OrdersRepository repository, IConnectionFactory connectionFactory, ILogger<OutboxPublisher> logger) : BackgroundService
    {
        public const string PaymentRequestedQueue = "payment.requested";

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    using var connection = connectionFactory.CreateConnection();
                    using var channel = connection.CreateModel();
                    channel.QueueDeclare(PaymentRequestedQueue, durable: true, exclusive: false, autoDelete: false, arguments: null);
                    channel.ConfirmSelect();
                    logger.LogInformation("Orders OutboxPublisher connected to RabbitMQ.");

                    while (!stoppingToken.IsCancellationRequested && connection.IsOpen && channel.IsOpen)
                    {
                        var sent = await repository.ProcessOutboxBatchAsync(msg =>
                        {
                            var props = channel.CreateBasicProperties();
                            props.Persistent = true;
                            props.ContentType = "application/json";
                            props.MessageId = msg.Id.ToString();
                            props.Type = msg.EventType;
                            channel.BasicPublish("", PaymentRequestedQueue, false, props, Encoding.UTF8.GetBytes(msg.Payload));
                            channel.WaitForConfirmsOrDie(TimeSpan.FromSeconds(5));
                        }, 20, stoppingToken);

                        if (sent == 0) await Task.Delay(250, stoppingToken);
                    }
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { break; }
                catch (Exception ex)
                {
                    logger.LogWarning(ex, "Orders OutboxPublisher disconnected; retrying in 2s...");
                    await Task.Delay(2000, stoppingToken);
                }
            }
        }
    }

    public sealed class PaymentResultConsumer(OrdersRepository repository, IConnectionFactory connectionFactory, ILogger<PaymentResultConsumer> logger) : BackgroundService
    {
        public const string PaymentResultsQueue = "payment.results";
        private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                try
                {
                    using var connection = connectionFactory.CreateConnection();
                    using var channel = connection.CreateModel();
                    channel.QueueDeclare(PaymentResultsQueue, durable: true, exclusive: false, autoDelete: false, arguments: null);
                    channel.BasicQos(0, 10, false);

                    var consumer = new EventingBasicConsumer(channel);
                    var channelLock = new object();
                    consumer.Received += (_, ea) => _ = HandleAsync(channel, channelLock, ea, stoppingToken);
                    channel.BasicConsume(PaymentResultsQueue, autoAck: false, consumer);
                    logger.LogInformation("Orders PaymentResultConsumer listening on {Queue}.", PaymentResultsQueue);

                    while (!stoppingToken.IsCancellationRequested && connection.IsOpen && channel.IsOpen)
                        await Task.Delay(1000, stoppingToken);
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { break; }
                catch (Exception ex)
                {
                    logger.LogWarning(ex, "Orders PaymentResultConsumer disconnected; retrying in 2s...");
                    await Task.Delay(2000, stoppingToken);
                }
            }
        }

        private async Task HandleAsync(IModel channel, object channelLock, BasicDeliverEventArgs ea, CancellationToken ct)
        {
            try
            {
                var evt = JsonSerializer.Deserialize<PaymentResultEvent>(Encoding.UTF8.GetString(ea.Body.ToArray()), JsonOptions);
                if (evt is null)
                {
                    lock (channelLock) channel.BasicReject(ea.DeliveryTag, requeue: false);
                    return;
                }

                await repository.ApplyPaymentResultAsync(evt.OrderId, evt.Success, evt.Reason, ct);
                lock (channelLock) channel.BasicAck(ea.DeliveryTag, multiple: false);
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Error applying payment result; requeuing.");
                try { lock (channelLock) channel.BasicNack(ea.DeliveryTag, multiple: false, requeue: true); } catch { }
            }
        }
    }
}
