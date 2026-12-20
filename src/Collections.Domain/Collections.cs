namespace Collections.Domain;

/// <summary>Arrears stages by days past due (DPD). Each stage has its own treatment.</summary>
public enum Bucket { Current, Early, Dpd8To30, Dpd31To60, Dpd61To90, Dpd90Plus }

public enum ActionType { SmsReminder, AgentCall, DeviceLockRequest, ExternalAgencyReferral, CaseClosedNotice }

public enum CaseStatus { Open, Closed }

public sealed record CollectionAction(ActionType Type, string Reason);

/// <summary>Messages the worker consumes from the bus.</summary>
public abstract record CollectionsMessage(string MessageId, string AccountId, DateTimeOffset OccurredAt);
public sealed record AccountStatusChanged(string MessageId, string AccountId, DateTimeOffset OccurredAt, int DaysPastDue, decimal AmountOverdue, string Currency)
    : CollectionsMessage(MessageId, AccountId, OccurredAt);
public sealed record PromiseToPayMade(string MessageId, string AccountId, DateTimeOffset OccurredAt, DateOnly PromisedBy, decimal Amount)
    : CollectionsMessage(MessageId, AccountId, OccurredAt);

public static class CollectionsPolicy
{
    public static Bucket BucketFor(int dpd) => dpd switch
    {
        <= 0 => Bucket.Current,
        <= 7 => Bucket.Early,
        <= 30 => Bucket.Dpd8To30,
        <= 60 => Bucket.Dpd31To60,
        <= 90 => Bucket.Dpd61To90,
        _ => Bucket.Dpd90Plus,
    };

    /// <summary>
    /// Treatment when an account enters a bucket. Escalation (calls, device locks, agency referral) is held back
    /// while a promise to pay is still within its date; a reminder is still sent so the promise is not forgotten.
    /// </summary>
    public static IReadOnlyList<CollectionAction> ActionsOnEntering(Bucket bucket, bool promiseActive) => bucket switch
    {
        Bucket.Early => [new(ActionType.SmsReminder, "Payment missed: friendly reminder")],
        Bucket.Dpd8To30 when promiseActive => [new(ActionType.SmsReminder, "Reminder of promise to pay")],
        Bucket.Dpd8To30 => [new(ActionType.SmsReminder, "8+ days overdue"), new(ActionType.AgentCall, "Agent call: agree a payment plan")],
        Bucket.Dpd31To60 when promiseActive => [new(ActionType.SmsReminder, "Reminder of promise to pay")],
        Bucket.Dpd31To60 => [new(ActionType.DeviceLockRequest, "31+ days overdue: lock financed device"), new(ActionType.AgentCall, "Senior agent call")],
        Bucket.Dpd61To90 => [new(ActionType.AgentCall, "Final notice before referral")],
        Bucket.Dpd90Plus => [new(ActionType.ExternalAgencyReferral, "90+ days: refer to recovery agency")],
        _ => [],
    };
}

/// <summary>One open case per account in arrears. Only a change of bucket triggers new actions.</summary>
public sealed class CollectionCase
{
    public Guid Id { get; private set; }
    public string AccountId { get; private set; } = "";
    public Bucket Bucket { get; private set; }
    public CaseStatus Status { get; private set; }
    public int DaysPastDue { get; private set; }
    public decimal AmountOverdue { get; private set; }
    public DateOnly? PromisedBy { get; private set; }
    public DateTimeOffset OpenedAt { get; private set; }
    public DateTimeOffset UpdatedAt { get; private set; }
    public DateTimeOffset LastEventAt { get; private set; }

    private CollectionCase() { }

    public static CollectionCase Open(string accountId, DateTimeOffset now) => new()
    {
        Id = Guid.NewGuid(), AccountId = accountId, Bucket = Bucket.Current, Status = CaseStatus.Open, OpenedAt = now, UpdatedAt = now,
    };

    public bool PromiseActive(DateOnly today) => PromisedBy is { } d && today <= d;

    public IReadOnlyList<CollectionAction> Handle(AccountStatusChanged m, DateTimeOffset now)
    {
        // Out-of-order delivery: an older status must not undo a newer one.
        if (m.OccurredAt < LastEventAt) return [];
        LastEventAt = m.OccurredAt;
        DaysPastDue = m.DaysPastDue; AmountOverdue = m.AmountOverdue; UpdatedAt = now;

        var next = CollectionsPolicy.BucketFor(m.DaysPastDue);
        if (next == Bucket.Current)
        {
            var wasOpen = Status == CaseStatus.Open && Bucket != Bucket.Current;
            Bucket = next; Status = CaseStatus.Closed; PromisedBy = null;
            return wasOpen ? [new(ActionType.CaseClosedNotice, "Arrears cleared: thank-you message")] : [];
        }
        if (next == Bucket && Status == CaseStatus.Open) return [];
        Status = CaseStatus.Open;
        Bucket = next;
        return CollectionsPolicy.ActionsOnEntering(next, PromiseActive(DateOnly.FromDateTime(now.UtcDateTime)));
    }

    public void Handle(PromiseToPayMade m, DateTimeOffset now)
    {
        if (m.PromisedBy < DateOnly.FromDateTime(now.UtcDateTime)) throw new ArgumentException("Promise date is in the past.");
        PromisedBy = m.PromisedBy; UpdatedAt = now;
    }
}
