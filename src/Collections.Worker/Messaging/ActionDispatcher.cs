using Collections.Domain;
using Collections.Worker.Infrastructure;
using Microsoft.EntityFrameworkCore;

namespace Collections.Worker.Messaging;

/// <summary>Where actions go: an SMS provider, the call-centre task queue, the device-lock service.</summary>
public interface IActionGateway
{
    Task SendAsync(PendingAction action, CancellationToken ct);
}

public sealed class LoggingActionGateway(ILogger<LoggingActionGateway> log) : IActionGateway
{
    public Task SendAsync(PendingAction a, CancellationToken ct)
    {
        log.LogInformation("{Type} for account {AccountId}: {Reason}", a.Type, a.AccountId, a.Reason);
        return Task.CompletedTask;
    }
}

/// <summary>Sends pending actions with exponential back-off; after MaxAttempts an action is parked for an operator.</summary>
public sealed class ActionDispatcher(IServiceScopeFactory scopes, IActionGateway gateway, TimeProvider clock, CollectionsMetrics metrics, ILogger<ActionDispatcher> log) : BackgroundService
{
    public const int MaxAttempts = 6;

    public async Task<int> DispatchAsync(CancellationToken ct)
    {
        using var scope = scopes.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<CollectionsDbContext>();
        var now = clock.GetUtcNow();
        var due = (await db.Actions.Where(a => a.SentAt == null && a.Attempts < MaxAttempts).OrderBy(a => a.Id).Take(200).ToListAsync(ct))
            .Where(a => a.NextAttemptAt is null || a.NextAttemptAt <= now).Take(100).ToList();
        var sent = 0;
        foreach (var a in due)
        {
            try { await gateway.SendAsync(a, ct); a.SentAt = clock.GetUtcNow(); sent++; metrics.ActionSent(a.Type.ToString()); }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                a.Attempts++; a.LastError = ex.Message; a.NextAttemptAt = clock.GetUtcNow().AddSeconds(Math.Pow(2, a.Attempts) * 5);
                log.LogWarning(ex, "Action {Id} failed (attempt {Attempt})", a.Id, a.Attempts);
            }
        }
        await db.SaveChangesAsync(ct);
        return sent;
    }

    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(5), clock);
        while (await timer.WaitForNextTickAsync(ct))
        {
            try { await DispatchAsync(ct); }
            catch (Exception ex) when (ex is not OperationCanceledException) { log.LogError(ex, "Dispatch pass failed"); }
        }
    }
}
