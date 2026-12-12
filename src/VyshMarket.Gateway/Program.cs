using System.Text;
using VyshMarket.Gateway;

var builder = WebApplication.CreateBuilder(args);

var ordersUrl = Environment.GetEnvironmentVariable("ORDERS_SERVICE_URL") ?? "http://localhost:8081";
var paymentsUrl = Environment.GetEnvironmentVariable("PAYMENTS_SERVICE_URL") ?? "http://localhost:8082";
var timeoutSeconds = int.TryParse(Environment.GetEnvironmentVariable("UPSTREAM_TIMEOUT_SECONDS"), out var t) ? t : 10;

builder.Services.AddHttpClient("Orders", c => { c.BaseAddress = new Uri(ordersUrl.TrimEnd('/') + "/"); c.Timeout = TimeSpan.FromSeconds(timeoutSeconds); });
builder.Services.AddHttpClient("Payments", c => { c.BaseAddress = new Uri(paymentsUrl.TrimEnd('/') + "/"); c.Timeout = TimeSpan.FromSeconds(timeoutSeconds); });

var app = builder.Build();

app.MapGet("/", () => Results.Content(GatewayHtml.Home, "text/html; charset=utf-8"));
app.MapGet("/swagger", () => Results.Content(GatewayHtml.Swagger, "text/html; charset=utf-8"));
app.MapGet("/openapi.json", () => Results.Ok(GatewayHtml.BuildOpenApiSpec()));

app.MapGet("/health", async (IHttpClientFactory factory, CancellationToken ct) =>
{
    var ordersUp = await PingAsync(factory.CreateClient("Orders"), ct);
    var paymentsUp = await PingAsync(factory.CreateClient("Payments"), ct);
    return Results.Ok(new
    {
        service = "api-gateway",
        status = ordersUp && paymentsUp ? "ok" : "degraded",
        dependencies = new[] { new { service = "orders-service", up = ordersUp }, new { service = "payments-service", up = paymentsUp } }
    });
});

app.MapPost("/api/accounts", (HttpContext ctx, IHttpClientFactory f, CancellationToken ct) =>
    ForwardAsync(ctx, f.CreateClient("Payments"), "payments-service", HttpMethod.Post, "/accounts", ct));
app.MapPost("/api/accounts/top-up", (HttpContext ctx, IHttpClientFactory f, CancellationToken ct) =>
    ForwardAsync(ctx, f.CreateClient("Payments"), "payments-service", HttpMethod.Post, "/accounts/top-up", ct));
app.MapGet("/api/accounts/balance", (HttpContext ctx, IHttpClientFactory f, CancellationToken ct) =>
    ForwardAsync(ctx, f.CreateClient("Payments"), "payments-service", HttpMethod.Get, "/accounts/balance", ct));

app.MapPost("/api/orders", (HttpContext ctx, IHttpClientFactory f, CancellationToken ct) =>
    ForwardAsync(ctx, f.CreateClient("Orders"), "orders-service", HttpMethod.Post, "/orders", ct));
app.MapGet("/api/orders", (HttpContext ctx, IHttpClientFactory f, CancellationToken ct) =>
    ForwardAsync(ctx, f.CreateClient("Orders"), "orders-service", HttpMethod.Get, "/orders", ct));
app.MapGet("/api/orders/{orderId:guid}", (Guid orderId, HttpContext ctx, IHttpClientFactory f, CancellationToken ct) =>
    ForwardAsync(ctx, f.CreateClient("Orders"), "orders-service", HttpMethod.Get, $"/orders/{orderId}", ct));

app.Run();

static async Task<bool> PingAsync(HttpClient client, CancellationToken ct)
{
    try { using var resp = await client.GetAsync("/health", ct); return resp.IsSuccessStatusCode; }
    catch { return false; }
}

static async Task<IResult> ForwardAsync(HttpContext ctx, HttpClient client, string serviceName, HttpMethod method, string targetPath, CancellationToken ct)
{
    try
    {
        using var reqMsg = new HttpRequestMessage(method, targetPath + ctx.Request.QueryString.Value);
        if (ctx.Request.Headers.TryGetValue("X-User-Id", out var userId))
            reqMsg.Headers.TryAddWithoutValidation("X-User-Id", userId.ToArray());

        if (method == HttpMethod.Post || method == HttpMethod.Put || method == HttpMethod.Patch)
        {
            using var reader = new StreamReader(ctx.Request.Body, Encoding.UTF8);
            var body = await reader.ReadToEndAsync(ct);
            if (!string.IsNullOrEmpty(body))
                reqMsg.Content = new StringContent(body, Encoding.UTF8, "application/json");
        }

        using var resp = await client.SendAsync(reqMsg, ct);
        var text = await resp.Content.ReadAsStringAsync(ct);
        var contentType = resp.Content.Headers.ContentType?.ToString() ?? "application/json; charset=utf-8";
        return Results.Content(text, contentType, Encoding.UTF8, (int)resp.StatusCode);
    }
    catch (TaskCanceledException)
    {
        return Results.Json(new { error = "gateway_timeout", failedService = serviceName, message = $"Сервис {serviceName} не ответил вовремя." }, statusCode: 504);
    }
    catch (HttpRequestException)
    {
        return Results.Json(new { error = "service_unavailable", failedService = serviceName, message = $"Сервис {serviceName} временно недоступен." }, statusCode: 503);
    }
}

namespace VyshMarket.Gateway
{
    public static class GatewayHtml
    {
        public static object BuildOpenApiSpec()
        {
            var userIdHeader = new
            {
                name = "X-User-Id",
                @in = "header",
                required = true,
                schema = new { type = "string", example = "student-42" }
            };

            return new
            {
                openapi = "3.0.3",
                info = new
                {
                    title = "ВышМаркет API",
                    version = "1.0.0",
                    description = "API Gateway для Payments Service и Orders Service (Transactional Outbox + Inbox, effectively exactly-once, CAS)."
                },
                paths = new Dictionary<string, object>
                {
                    ["/health"] = new
                    {
                        get = new
                        {
                            summary = "Статус Gateway и сервисов",
                            tags = new[] { "System" },
                            responses = new Dictionary<string, object> { ["200"] = new { description = "OK" } }
                        }
                    },
                    ["/api/accounts"] = new
                    {
                        post = new
                        {
                            summary = "Создать счёт пользователя",
                            tags = new[] { "Payments" },
                            parameters = new[] { userIdHeader },
                            responses = new Dictionary<string, object>
                            {
                                ["201"] = new { description = "Счёт создан" },
                                ["409"] = new { description = "Счёт уже существует" }
                            }
                        }
                    },
                    ["/api/accounts/top-up"] = new
                    {
                        post = new
                        {
                            summary = "Пополнить счёт (CAS)",
                            tags = new[] { "Payments" },
                            parameters = new[] { userIdHeader },
                            requestBody = new
                            {
                                required = true,
                                content = new Dictionary<string, object>
                                {
                                    ["application/json"] = new
                                    {
                                        schema = new
                                        {
                                            type = "object",
                                            required = new[] { "amount" },
                                            properties = new { amount = new { type = "number", example = 500 } }
                                        }
                                    }
                                }
                            },
                            responses = new Dictionary<string, object>
                            {
                                ["200"] = new { description = "Счёт пополнен" },
                                ["404"] = new { description = "Счёт не найден" }
                            }
                        }
                    },
                    ["/api/accounts/balance"] = new
                    {
                        get = new
                        {
                            summary = "Посмотреть баланс счёта",
                            tags = new[] { "Payments" },
                            parameters = new[] { userIdHeader },
                            responses = new Dictionary<string, object>
                            {
                                ["200"] = new { description = "Баланс и версия" },
                                ["404"] = new { description = "Счёт не найден" }
                            }
                        }
                    },
                    ["/api/orders"] = new
                    {
                        post = new
                        {
                            summary = "Создать заказ (асинхронная оплата)",
                            tags = new[] { "Orders" },
                            parameters = new[] { userIdHeader },
                            requestBody = new
                            {
                                required = true,
                                content = new Dictionary<string, object>
                                {
                                    ["application/json"] = new
                                    {
                                        schema = new
                                        {
                                            type = "object",
                                            required = new[] { "amount", "description" },
                                            properties = new
                                            {
                                                amount = new { type = "number", example = 120 },
                                                description = new { type = "string", example = "Кружка «Я сдал КПО»" }
                                            }
                                        }
                                    }
                                }
                            },
                            responses = new Dictionary<string, object> { ["202"] = new { description = "Заказ создан (NEW)" } }
                        },
                        get = new
                        {
                            summary = "Список заказов пользователя",
                            tags = new[] { "Orders" },
                            parameters = new[] { userIdHeader },
                            responses = new Dictionary<string, object> { ["200"] = new { description = "Список заказов" } }
                        }
                    },
                    ["/api/orders/{orderId}"] = new
                    {
                        get = new
                        {
                            summary = "Статус отдельного заказа",
                            tags = new[] { "Orders" },
                            parameters = new object[]
                            {
                                new { name = "orderId", @in = "path", required = true, schema = new { type = "string", format = "uuid" } },
                                new { name = "X-User-Id", @in = "header", required = false, schema = new { type = "string", example = "student-42" } }
                            },
                            responses = new Dictionary<string, object>
                            {
                                ["200"] = new { description = "Заказ" },
                                ["404"] = new { description = "Не найден" }
                            }
                        }
                    }
                }
            };
        }

        public const string Swagger = @"<!doctype html>
<html lang=""ru"">
<head>
  <meta charset=""utf-8"" />
  <meta name=""viewport"" content=""width=device-width, initial-scale=1"" />
  <title>ВышМаркет — Swagger UI</title>
  <link rel=""stylesheet"" href=""https://unpkg.com/swagger-ui-dist@5/swagger-ui.css"" />
</head>
<body>
  <div id=""swagger-ui""></div>
  <script src=""https://unpkg.com/swagger-ui-dist@5/swagger-ui-bundle.js""></script>
  <script>SwaggerUIBundle({ url: '/openapi.json', dom_id: '#swagger-ui' });</script>
</body>
</html>";

        public const string Home = @"<!doctype html>
<html lang=""ru"">
<head>
  <meta charset=""utf-8"" />
  <meta name=""viewport"" content=""width=device-width, initial-scale=1"" />
  <title>ВышМаркет</title>
  <style>
    :root { --bg: #0f172a; --card: #1e293b; --accent: #38bdf8; --ok: #22c55e; --bad: #ef4444; --text: #f8fafc; --muted: #94a3b8; }
    * { box-sizing: border-box; }
    body { margin: 0; font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', Roboto, sans-serif; background: var(--bg); color: var(--text); padding: 24px; }
    .container { max-width: 960px; margin: 0 auto; }
    header { display: flex; justify-content: space-between; align-items: center; flex-wrap: wrap; gap: 12px; margin-bottom: 24px; }
    h1 { margin: 0; font-size: 26px; }
    .links a { color: var(--accent); margin-left: 14px; text-decoration: none; font-weight: 500; }
    .grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(300px, 1fr)); gap: 16px; margin-bottom: 20px; }
    .card { background: var(--card); border-radius: 12px; padding: 18px; border: 1px solid #334155; }
    .card h2 { margin: 0 0 12px; font-size: 18px; }
    label { display: block; font-size: 13px; color: var(--muted); margin-bottom: 4px; }
    input { width: 100%; padding: 9px 10px; border-radius: 8px; border: 1px solid #475569; background: #0f172a; color: var(--text); margin-bottom: 10px; }
    button { padding: 9px 14px; border: none; border-radius: 8px; background: var(--accent); color: #0f172a; font-weight: 600; cursor: pointer; margin-right: 6px; margin-bottom: 6px; }
    button.secondary { background: #334155; color: var(--text); }
    .catalog { display: grid; grid-template-columns: repeat(auto-fit, minmax(190px, 1fr)); gap: 10px; margin-top: 10px; }
    .item { background: #0f172a; border: 1px solid #334155; border-radius: 10px; padding: 12px; display: flex; flex-direction: column; justify-content: space-between; gap: 8px; }
    .badge { display: inline-block; padding: 3px 8px; border-radius: 999px; font-size: 12px; font-weight: 700; }
    .NEW { background: #3b82f6; color: white; }
    .FINISHED { background: var(--ok); color: #052e16; }
    .CANCELLED { background: var(--bad); color: white; }
    .msg { margin-top: 8px; font-size: 13px; color: var(--muted); min-height: 18px; }
    table { width: 100%; border-collapse: collapse; font-size: 14px; }
    th, td { text-align: left; padding: 8px; border-bottom: 1px solid #334155; }
    .muted { color: var(--muted); font-size: 13px; }
  </style>
</head>
<body>
  <div class=""container"">
    <header>
      <div><h1>❄️ ВышМаркет</h1><div class=""muted"">Асинхронная оплата: Transactional Outbox + Inbox + CAS</div></div>
      <div class=""links""><a href=""/swagger"" target=""_blank"">Swagger UI</a><a href=""/health"" target=""_blank"">Health</a></div>
    </header>
    <div class=""grid"">
      <div class=""card"">
        <h2>👤 Пользователь и счёт</h2>
        <label>user_id (X-User-Id)</label>
        <input id=""userId"" value=""student-42"" />
        <button onclick=""createAccount()"">Создать счёт</button>
        <button class=""secondary"" onclick=""refreshAll()"">Обновить</button>
        <div style=""margin-top:12px;"">
          <label>Сумма пополнения</label>
          <input id=""topUpAmount"" type=""number"" value=""300"" min=""1"" />
          <button onclick=""topUp()"">Пополнить счёт</button>
        </div>
        <div id=""balanceBox"" style=""margin-top:10px; font-size:16px; font-weight:600;"">Баланс: —</div>
        <div id=""accountMsg"" class=""msg""></div>
      </div>
      <div class=""card"">
        <h2>🎁 Быстрый заказ</h2>
        <div class=""catalog"">
          <div class=""item""><div><b>Кружка «Я сдал КПО»</b><div class=""muted"">120 ❄️</div></div><button onclick=""buy(120, 'Кружка «Я сдал КПО»')"">Купить</button></div>
          <div class=""item""><div><b>Inbox для чайников</b><div class=""muted"">90 ❄️</div></div><button onclick=""buy(90, 'Книга «Inbox для чайников»')"">Купить</button></div>
          <div class=""item""><div><b>CAS и другие страшилки</b><div class=""muted"">90 ❄️</div></div><button onclick=""buy(90, 'Книга «CAS и другие страшилки»')"">Купить</button></div>
          <div class=""item""><div><b>Термос «Горячий фикс»</b><div class=""muted"">250 ❄️</div></div><button onclick=""buy(250, 'Термос «Горячий фикс»')"">Купить</button></div>
        </div>
        <div id=""orderMsg"" class=""msg""></div>
      </div>
    </div>
    <div class=""card"">
      <h2>📦 Заказы пользователя</h2>
      <table>
        <thead><tr><th>Описание</th><th>Сумма</th><th>Статус</th><th>Причина</th><th>ID</th></tr></thead>
        <tbody id=""ordersBody""><tr><td colspan=""5"" class=""muted"">Нажмите «Обновить» или создайте заказ</td></tr></tbody>
      </table>
    </div>
  </div>
  <script>
    const uid = () => document.getElementById('userId').value.trim();
    async function createAccount() {
      const r = await fetch('/api/accounts', { method: 'POST', headers: { 'X-User-Id': uid() } });
      const d = await r.json();
      document.getElementById('accountMsg').textContent = r.ok ? 'Счёт создан!' : (d.error || 'Ошибка');
      await refreshAll();
    }
    async function topUp() {
      const amount = Number(document.getElementById('topUpAmount').value);
      const r = await fetch('/api/accounts/top-up', { method: 'POST', headers: { 'Content-Type': 'application/json', 'X-User-Id': uid() }, body: JSON.stringify({ amount }) });
      const d = await r.json();
      document.getElementById('accountMsg').textContent = r.ok ? `Пополнено! Баланс: ${d.balance} (v${d.version})` : (d.error || 'Ошибка');
      await refreshAll();
    }
    async function buy(amount, description) {
      const r = await fetch('/api/orders', { method: 'POST', headers: { 'Content-Type': 'application/json', 'X-User-Id': uid() }, body: JSON.stringify({ amount, description }) });
      const d = await r.json();
      document.getElementById('orderMsg').textContent = r.ok ? `Заказ ${d.id.slice(0,8)} создан (${d.status}), ждём оплату...` : (d.error || 'Ошибка');
      await refreshAll(); setTimeout(refreshAll, 700); setTimeout(refreshAll, 1600);
    }
    async function refreshAll() {
      const br = await fetch('/api/accounts/balance', { headers: { 'X-User-Id': uid() } });
      document.getElementById('balanceBox').textContent = br.ok ? (({ balance, version }) => `Баланс: ${balance} ❄️ (v${version})`)(await br.json()) : 'Баланс: счёт не создан';
      const or = await fetch('/api/orders', { headers: { 'X-User-Id': uid() } });
      if (!or.ok) return;
      const orders = await or.json();
      document.getElementById('ordersBody').innerHTML = orders.length
        ? orders.map(o => `<tr><td>${o.description}</td><td>${o.amount} ❄️</td><td><span class='badge ${o.status}'>${o.status}</span></td><td class='muted'>${o.failureReason || '—'}</td><td class='muted'>${o.id.slice(0,8)}…</td></tr>`).join('')
        : '<tr><td colspan=""5"" class=""muted"">Заказов пока нет</td></tr>';
    }
    refreshAll();
  </script>
</body>
</html>";
    }
}
