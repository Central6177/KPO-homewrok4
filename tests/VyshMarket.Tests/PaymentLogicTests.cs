using VyshMarket.Payments;

namespace VyshMarket.Tests;

public sealed class PaymentLogicTests
{
    [Fact]
    public void CreateAccount_AllowsOnlyOneAccountPerUser()
    {
        var engine = new InMemoryPaymentEngine();

        Assert.True(engine.CreateAccount("user-1"));
        Assert.False(engine.CreateAccount("user-1"));
        Assert.Equal((0m, 0L), engine.GetAccount("user-1"));
    }

    [Fact]
    public void DuplicatePaymentRequest_DebitsMoneyExactlyOnce()
    {
        var engine = new InMemoryPaymentEngine();
        engine.CreateAccount("user-1");
        engine.TopUp("user-1", 500m);

        var orderId = Guid.NewGuid();
        var evt1 = new PaymentRequestedEvent(Guid.NewGuid(), orderId, "user-1", 120m, DateTimeOffset.UtcNow);
        var evt2 = new PaymentRequestedEvent(Guid.NewGuid(), orderId, "user-1", 120m, DateTimeOffset.UtcNow);

        Assert.True(engine.EnqueueInbox(evt1));
        Assert.False(engine.EnqueueInbox(evt2));

        var firstResult = engine.ProcessOrder(orderId);
        var secondResult = engine.ProcessOrder(orderId);

        Assert.NotNull(firstResult);
        Assert.True(firstResult!.Success);
        Assert.Null(secondResult);

        Assert.Equal(380m, engine.GetAccount("user-1")!.Value.Balance);
        Assert.Single(engine.Outbox);
    }

    [Fact]
    public void PaymentFails_WhenAccountDoesNotExist()
    {
        var engine = new InMemoryPaymentEngine();
        var orderId = Guid.NewGuid();

        engine.EnqueueInbox(new PaymentRequestedEvent(Guid.NewGuid(), orderId, "ghost", 90m, DateTimeOffset.UtcNow));
        var result = engine.ProcessOrder(orderId);

        Assert.NotNull(result);
        Assert.False(result!.Success);
        Assert.Equal("Account not found", result.Reason);
    }

    [Fact]
    public void PaymentFails_WhenInsufficientFunds_AndBalanceRemainsUnchanged()
    {
        var engine = new InMemoryPaymentEngine();
        engine.CreateAccount("user-2");
        engine.TopUp("user-2", 50m);

        var orderId = Guid.NewGuid();
        engine.EnqueueInbox(new PaymentRequestedEvent(Guid.NewGuid(), orderId, "user-2", 120m, DateTimeOffset.UtcNow));
        var result = engine.ProcessOrder(orderId);

        Assert.NotNull(result);
        Assert.False(result!.Success);
        Assert.Equal("Insufficient funds", result.Reason);
        Assert.Equal(50m, engine.GetAccount("user-2")!.Value.Balance);
    }

    [Fact]
    public async Task ParallelTopUpsAndDebits_DoNotLoseUpdatesWithCas()
    {
        var engine = new InMemoryPaymentEngine();
        engine.CreateAccount("concurrent-user");
        engine.TopUp("concurrent-user", 1000m);

        var topUpTasks = Enumerable.Range(0, 50)
            .Select(_ => Task.Run(() => engine.TopUp("concurrent-user", 10m)));

        var orderIds = Enumerable.Range(0, 50).Select(_ => Guid.NewGuid()).ToArray();
        foreach (var id in orderIds)
        {
            engine.EnqueueInbox(new PaymentRequestedEvent(Guid.NewGuid(), id, "concurrent-user", 15m, DateTimeOffset.UtcNow));
        }

        var debitTasks = orderIds
            .Select(id => Task.Run(() => engine.ProcessOrder(id)));

        await Task.WhenAll(topUpTasks.Cast<Task>().Concat(debitTasks));

        var account = engine.GetAccount("concurrent-user")!.Value;
        Assert.Equal(750m, account.Balance);
        Assert.Equal(101L, account.Version);
        Assert.Equal(50, engine.Outbox.Count(r => r.Success));
    }

    [Fact]
    public async Task ParallelDuplicateDelivery_OfSameOrder_DebitsOnlyOnce()
    {
        var engine = new InMemoryPaymentEngine();
        engine.CreateAccount("dup-user");
        engine.TopUp("dup-user", 200m);

        var orderId = Guid.NewGuid();
        var evt = new PaymentRequestedEvent(Guid.NewGuid(), orderId, "dup-user", 100m, DateTimeOffset.UtcNow);
        engine.EnqueueInbox(evt);

        var results = await Task.WhenAll(
            Enumerable.Range(0, 20).Select(_ => Task.Run(() => engine.ProcessOrder(orderId))));

        Assert.Single(results, r => r is not null);
        Assert.Equal(100m, engine.GetAccount("dup-user")!.Value.Balance);
        Assert.Single(engine.Outbox);
    }
}
