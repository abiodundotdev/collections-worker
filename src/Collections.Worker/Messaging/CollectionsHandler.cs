using System.Text.Json;
using Collections.Domain;
using Collections.Worker.Infrastructure;
using Microsoft.EntityFrameworkCore;

namespace Collections.Worker.Messaging;

public enum HandleResult { Processed, Duplicate, Invalid }

/// <summary>
/// Handles one message in one database transaction, under a lock on the account: inbox check, case update, new
/// actions, inbox record. Either all of it commits or none of it does, so a crash mid-way simply means Kafka redelivers.
/// </summary>
public sealed class CollectionsHandler(CollectionsDbContext db, AccountLock locks, TimeProvider clock, CollectionsMetrics metrics, ILogger<CollectionsHandler> log)
{
    public static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    public async Task<HandleResult> HandleAsync(CollectionsMessage message, CancellationToken ct)
    {
        if (string.IsNullOrWhiteSpace(message.MessageId) || string.IsNullOrWhiteSpace(message.AccountId)) return HandleResult.Invalid;

        var now = clock.GetUtcNow();
        await using var tx = await db.Database.BeginTransactionAsync(ct);
        await using var held = await locks.AcquireAsync(db, message.AccountId, ct);
        if (await db.Inbox.AnyAsync(m => m.MessageId == message.MessageId, ct)) { metrics.Duplicate(); return HandleResult.Duplicate; }
        var @case = await db.Cases.FirstOrDefaultAsync(c => c.AccountId == message.AccountId, ct);
        if (@case is null) db.Cases.Add(@case = CollectionCase.Open(message.AccountId, now));

        switch (message)
        {
            case AccountStatusChanged s:
                foreach (var a in @case.Handle(s, now))
                    db.Actions.Add(new PendingAction { CaseId = @case.Id, AccountId = @case.AccountId, Type = a.Type, Reason = a.Reason, CreatedAt = now });
                break;
            case PromiseToPayMade p:
                try { @case.Handle(p, now); }
                catch (ArgumentException ex) { log.LogWarning("Rejected {MessageId}: {Reason}", p.MessageId, ex.Message); return HandleResult.Invalid; }
                break;
        }

        db.Inbox.Add(new ProcessedMessage { MessageId = message.MessageId, ProcessedAt = now });
        await db.SaveChangesAsync(ct);
        await tx.CommitAsync(ct);
        metrics.Message(message.GetType().Name);
        return HandleResult.Processed;
    }
}
