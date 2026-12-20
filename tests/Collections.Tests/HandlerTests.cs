using System.Diagnostics.Metrics;
using Collections.Domain;
using Collections.Worker.Infrastructure;
using Collections.Worker.Messaging;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;

namespace Collections.Tests;

public sealed record SentEvent(string Topic, string Key, string Payload, Guid EventId, string Type);

public sealed class FakeProducer : IEventProducer
{
    public System.Collections.Concurrent.ConcurrentQueue<SentEvent> Sent { get; } = new();
    public Task ProduceAsync(string topic, string key, string payload, Guid eventId, string eventType, CancellationToken ct,
        IReadOnlyDictionary<string, string>? extraHeaders = null)
    {
        Sent.Enqueue(new(topic, key, payload, eventId, eventType));
        return Task.CompletedTask;
    }
}

public sealed class FlakyGateway : IActionGateway
{
    public int FailuresLeft { get; set; }
    public List<PendingAction> Sent { get; } = [];
    public Task SendAsync(PendingAction a, CancellationToken ct)
    {
        if (FailuresLeft-- > 0) throw new HttpRequestException("SMS provider timeout");
        Sent.Add(a);
        return Task.CompletedTask;
    }
}

public sealed class HandlerTests : IDisposable
{
    private readonly ServiceProvider _sp;
    private readonly FakeTimeProvider _clock = new(new DateTimeOffset(2026, 4, 1, 9, 0, 0, TimeSpan.Zero));
    private readonly string _db = Path.Combine(Path.GetTempPath(), $"collections-{Guid.NewGuid():N}.db");

    public HandlerTests()
    {
        var s = new ServiceCollection();
        s.AddDbContext<CollectionsDbContext>(o => o.UseSqlite($"Data Source={_db}"));
        s.AddMetrics();
        s.AddLogging();
        s.AddSingleton<TimeProvider>(_clock);
        s.AddSingleton<CollectionsMetrics>();
        s.AddSingleton<AccountLock>();
        s.AddScoped<CollectionsHandler>();
        s.AddSingleton<IConfiguration>(new ConfigurationBuilder().Build());
        s.AddSingleton<FakeProducer>();
        s.AddSingleton<IEventProducer>(sp => sp.GetRequiredService<FakeProducer>());
        s.AddSingleton(new KafkaOptions { MaxAttempts = 2 });
        s.AddKafkaConsumer<KafkaCollectionsHandler>(new ConfigurationBuilder().Build(), "loan.status-changed", "collections.promises");
        _sp = s.BuildServiceProvider();
        using var scope = _sp.CreateScope();
        scope.ServiceProvider.GetRequiredService<CollectionsDbContext>().Database.EnsureCreated();
    }

    private async Task<HandleResult> Handle(CollectionsMessage m)
    {
        using var scope = _sp.CreateScope();
        return await scope.ServiceProvider.GetRequiredService<CollectionsHandler>().HandleAsync(m, default);
    }

    private T Db<T>(Func<CollectionsDbContext, T> q)
    {
        using var scope = _sp.CreateScope();
        return q(scope.ServiceProvider.GetRequiredService<CollectionsDbContext>());
    }

    [Fact]
    public async Task Redelivered_message_is_skipped_by_the_inbox()
    {
        var m = new AccountStatusChanged("msg-1", "acc-9", _clock.GetUtcNow(), 10, 2000m, "KES");
        Assert.Equal(HandleResult.Processed, await Handle(m));
        Assert.Equal(HandleResult.Duplicate, await Handle(m));
        Assert.Equal(2, Db(d => d.Actions.Count()));   // SMS + agent call, once
        Assert.Equal(1, Db(d => d.Cases.Count()));
    }

    [Fact]
    public async Task Kafka_events_from_servicing_and_promises_drive_the_case()
    {
        var worker = _sp.GetRequiredService<KafkaConsumerWorker<KafkaCollectionsHandler>>();
        var loan = Guid.NewGuid();
        var status = $$"""{"loanId":"{{loan}}","status":"InArrears","daysPastDue":10,"amountOverdue":11500,"currency":"NGN","at":"2026-04-01T09:00:00Z"}""";
        Assert.Equal(ProcessOutcome.Handled, await worker.ProcessAsync("loan.status-changed", loan.ToString(), status, null, default));
        Assert.Equal(ProcessOutcome.Handled, await worker.ProcessAsync("loan.status-changed", loan.ToString(), status, null, default)); // re-published: inbox skips it
        Assert.Equal(2, Db(d => d.Actions.Count(a => a.AccountId == loan.ToString())));

        var promise = $$"""{"promiseId":"p-1","loanId":"{{loan}}","promisedBy":"2026-04-10","amount":11500,"at":"2026-04-01T10:00:00Z"}""";
        Assert.Equal(ProcessOutcome.Handled, await worker.ProcessAsync("collections.promises", loan.ToString(), promise, null, default));
        Assert.Equal(new DateOnly(2026, 4, 10), Db(d => d.Cases.Single(c => c.AccountId == loan.ToString()).PromisedBy));

        Assert.Equal(ProcessOutcome.DeadLettered, await worker.ProcessAsync("loan.status-changed", "k", "{broken", null, default));
        var badPromise = $$"""{"promiseId":"p-2","loanId":"{{loan}}","promisedBy":"2026-01-01","amount":1,"at":"2026-04-01T10:00:00Z"}""";
        Assert.Equal(ProcessOutcome.DeadLettered, await worker.ProcessAsync("collections.promises", "k", badPromise, null, default));
        Assert.Equal(2, _sp.GetRequiredService<FakeProducer>().Sent.Count(e => e.Topic.EndsWith(".DLT")));
    }

    [Fact]
    public async Task Concurrent_events_for_one_account_open_one_case_and_lose_no_update()
    {
        // A status change and promises for a brand-new account arrive on different consumer threads at once.
        var account = "acc-race";
        var tasks = new List<Task<HandleResult>> { Handle(new AccountStatusChanged("race-s", account, _clock.GetUtcNow(), 12, 900m, "NGN")) };
        tasks.AddRange(Enumerable.Range(1, 5).Select(i => Handle(new PromiseToPayMade($"race-p{i}", account, _clock.GetUtcNow().AddMinutes(i), new DateOnly(2026, 4, 5 + i), 900m))));
        var results = await Task.WhenAll(tasks);
        Assert.All(results, r => Assert.Equal(HandleResult.Processed, r));
        Assert.Equal(1, Db(d => d.Cases.Count(c => c.AccountId == account)));
        Assert.Equal(6, Db(d => d.Inbox.Count(m => m.MessageId.StartsWith("race-"))));
        Assert.Equal(12, Db(d => d.Cases.Single(c => c.AccountId == account).DaysPastDue));
    }

    [Fact]
    public async Task Actions_are_published_to_kafka_keyed_by_account_with_a_stable_event_id()
    {
        await Handle(new AccountStatusChanged("msg-k", "acc-k", _clock.GetUtcNow(), 3, 100m, "NGN"));
        var producer = _sp.GetRequiredService<FakeProducer>();
        var gateway = new KafkaActionGateway(producer, _sp.GetRequiredService<IConfiguration>());
        var dispatcher = new ActionDispatcher(_sp.GetRequiredService<IServiceScopeFactory>(), gateway, _clock,
            _sp.GetRequiredService<CollectionsMetrics>(), NullLogger<ActionDispatcher>.Instance);
        Assert.True(await dispatcher.DispatchAsync(default) >= 1);
        var sent = Assert.Single(producer.Sent, e => e.Topic == "collections.actions" && e.Key == "acc-k");
        Assert.Equal("collections.SmsReminder", sent.Type);
        Assert.Contains("\"type\":\"SmsReminder\"", sent.Payload);
    }

    [Fact]
    public async Task Invalid_messages_are_reported_for_dead_lettering()
    {
        Assert.Equal(HandleResult.Invalid, await Handle(new AccountStatusChanged("", "acc-3", _clock.GetUtcNow(), 5, 1m, "NGN")));
        Assert.Equal(HandleResult.Invalid, await Handle(new PromiseToPayMade("m4", "acc-3", _clock.GetUtcNow(), new DateOnly(2026, 1, 1), 1m)));
    }

    [Fact]
    public async Task Dispatcher_retries_failed_actions_with_backoff()
    {
        await Handle(new AccountStatusChanged("msg-5", "acc-5", _clock.GetUtcNow(), 2, 100m, "NGN"));
        var gateway = new FlakyGateway { FailuresLeft = 1 };
        var dispatcher = new ActionDispatcher(_sp.GetRequiredService<IServiceScopeFactory>(), gateway, _clock,
            _sp.GetRequiredService<CollectionsMetrics>(), NullLogger<ActionDispatcher>.Instance);

        Assert.Equal(0, await dispatcher.DispatchAsync(default));   // provider down
        Assert.Equal(0, await dispatcher.DispatchAsync(default));   // waiting out the back-off
        _clock.Advance(TimeSpan.FromMinutes(1));
        Assert.Equal(1, await dispatcher.DispatchAsync(default));
        Assert.Equal(ActionType.SmsReminder, Assert.Single(gateway.Sent).Type);
        Assert.Equal(1, Db(d => d.Actions.Single().Attempts));
    }

    public void Dispose() { _sp.Dispose(); File.Delete(_db); }
}
