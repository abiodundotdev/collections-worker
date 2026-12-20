using System.Collections.Concurrent;
using Microsoft.EntityFrameworkCore;

namespace Collections.Worker.Infrastructure;

/// <summary>
/// Mutual exclusion per account. Status changes and promises to pay arrive on different topics (so on different
/// partitions and consumer threads), and both update the same case. Without a lock, two of them could each read the
/// case, change it, and the later save would overwrite the earlier one, or both could try to open the case.
///
/// PostgreSQL: a transaction-scoped advisory lock on a hash of the account id, held across every replica and
/// released on commit. SQLite (tests): an in-process lock per account.
/// </summary>
public sealed class AccountLock
{
    private readonly ConcurrentDictionary<string, SemaphoreSlim> _local = new();

    /// <summary>Must be called inside an open transaction.</summary>
    public async Task<IAsyncDisposable> AcquireAsync(CollectionsDbContext db, string accountId, CancellationToken ct)
    {
        if (db.Database.IsNpgsql())
        {
            await db.Database.ExecuteSqlInterpolatedAsync($"select pg_advisory_xact_lock(hashtextextended({accountId}, 0))", ct);
            return NoRelease.Instance;
        }
        var gate = _local.GetOrAdd(accountId, _ => new SemaphoreSlim(1, 1));
        await gate.WaitAsync(ct);
        return new Release(gate);
    }

    private sealed class Release(SemaphoreSlim gate) : IAsyncDisposable
    {
        public ValueTask DisposeAsync() { gate.Release(); return ValueTask.CompletedTask; }
    }

    private sealed class NoRelease : IAsyncDisposable
    {
        public static readonly NoRelease Instance = new();
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
