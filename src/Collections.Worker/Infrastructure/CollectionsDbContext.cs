using Collections.Domain;
using Microsoft.EntityFrameworkCore;

namespace Collections.Worker.Infrastructure;

/// <summary>Inbox: ids of messages already handled. Lets an at-least-once bus deliver twice without double actions.</summary>
public sealed class ProcessedMessage
{
    public string MessageId { get; set; } = "";
    public DateTimeOffset ProcessedAt { get; set; }
}

/// <summary>An action waiting to be sent (SMS, call task, device lock). Written with the case change, sent by the dispatcher.</summary>
public sealed class PendingAction
{
    public long Id { get; set; }
    public Guid CaseId { get; set; }
    public string AccountId { get; set; } = "";
    public ActionType Type { get; set; }
    public string Reason { get; set; } = "";
    public DateTimeOffset CreatedAt { get; set; }
    public DateTimeOffset? SentAt { get; set; }
    public int Attempts { get; set; }
    public DateTimeOffset? NextAttemptAt { get; set; }
    public string? LastError { get; set; }
}

public sealed class CollectionsDbContext(DbContextOptions<CollectionsDbContext> options) : DbContext(options)
{
    public DbSet<CollectionCase> Cases => Set<CollectionCase>();
    public DbSet<ProcessedMessage> Inbox => Set<ProcessedMessage>();
    public DbSet<PendingAction> Actions => Set<PendingAction>();

    protected override void OnModelCreating(ModelBuilder b)
    {
        b.Entity<CollectionCase>(e =>
        {
            e.ToTable("collection_cases");
            e.HasIndex(x => x.AccountId).IsUnique();
            e.HasIndex(x => new { x.Status, x.Bucket });
            e.Property(x => x.Bucket).HasConversion<string>().HasMaxLength(20);
            e.Property(x => x.Status).HasConversion<string>().HasMaxLength(10);
            e.Property(x => x.AmountOverdue).HasPrecision(18, 2);
        });
        b.Entity<ProcessedMessage>(e => { e.ToTable("inbox"); e.HasKey(x => x.MessageId); });
        b.Entity<PendingAction>(e =>
        {
            e.ToTable("collection_actions");
            e.HasIndex(x => x.SentAt);
            e.Property(x => x.Type).HasConversion<string>().HasMaxLength(30);
        });
    }
}
