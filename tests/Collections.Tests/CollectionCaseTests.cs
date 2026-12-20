using Collections.Domain;

namespace Collections.Tests;

public class CollectionCaseTests
{
    private static readonly DateTimeOffset T0 = new(2026, 4, 1, 9, 0, 0, TimeSpan.Zero);
    private static AccountStatusChanged Status(int dpd, int minutes = 0) => new(Guid.NewGuid().ToString(), "acc-1", T0.AddMinutes(minutes), dpd, 1500m, "KES");

    [Theory]
    [InlineData(0, Bucket.Current)]
    [InlineData(3, Bucket.Early)]
    [InlineData(8, Bucket.Dpd8To30)]
    [InlineData(30, Bucket.Dpd8To30)]
    [InlineData(31, Bucket.Dpd31To60)]
    [InlineData(61, Bucket.Dpd61To90)]
    [InlineData(91, Bucket.Dpd90Plus)]
    public void Days_past_due_map_to_buckets(int dpd, Bucket expected) => Assert.Equal(expected, CollectionsPolicy.BucketFor(dpd));

    [Fact]
    public void Actions_fire_only_when_the_bucket_changes()
    {
        var c = CollectionCase.Open("acc-1", T0);
        Assert.Single(c.Handle(Status(2), T0));                 // Early: SMS reminder
        Assert.Empty(c.Handle(Status(5, 1), T0));               // still Early: nothing new
        var escalation = c.Handle(Status(9, 2), T0);
        Assert.Contains(escalation, a => a.Type == ActionType.AgentCall);
        Assert.Equal(Bucket.Dpd8To30, c.Bucket);
    }

    [Fact]
    public void Active_promise_to_pay_holds_back_escalation_but_keeps_a_reminder()
    {
        var c = CollectionCase.Open("acc-1", T0);
        c.Handle(Status(9), T0);
        c.Handle(new PromiseToPayMade("p1", "acc-1", T0, DateOnly.FromDateTime(T0.UtcDateTime).AddDays(7), 1500m), T0);
        var actions = c.Handle(Status(31, 1), T0);
        Assert.DoesNotContain(actions, a => a.Type == ActionType.DeviceLockRequest);
        Assert.Contains(actions, a => a.Type == ActionType.SmsReminder);
    }

    [Fact]
    public void Broken_promise_escalates_to_a_device_lock_request()
    {
        var c = CollectionCase.Open("acc-1", T0);
        c.Handle(new PromiseToPayMade("p1", "acc-1", T0, DateOnly.FromDateTime(T0.UtcDateTime).AddDays(2), 1500m), T0);
        var later = T0.AddDays(10);
        var actions = c.Handle(Status(35, 60 * 24 * 10), later);
        Assert.Contains(actions, a => a.Type == ActionType.DeviceLockRequest);
    }

    [Fact]
    public void Older_message_delivered_late_cannot_undo_a_newer_status()
    {
        var c = CollectionCase.Open("acc-1", T0);
        c.Handle(Status(40, 10), T0);
        Assert.Empty(c.Handle(Status(0, 5), T0)); // stale "paid" message
        Assert.Equal(Bucket.Dpd31To60, c.Bucket);
        Assert.Equal(CaseStatus.Open, c.Status);
    }

    [Fact]
    public void Clearing_arrears_closes_the_case_with_a_thank_you()
    {
        var c = CollectionCase.Open("acc-1", T0);
        c.Handle(Status(12), T0);
        var actions = c.Handle(Status(0, 1), T0);
        Assert.Equal(CaseStatus.Closed, c.Status);
        Assert.Equal(ActionType.CaseClosedNotice, Assert.Single(actions).Type);
    }

    [Fact]
    public void Promise_dated_in_the_past_is_rejected()
    {
        var c = CollectionCase.Open("acc-1", T0);
        Assert.Throws<ArgumentException>(() => c.Handle(new PromiseToPayMade("p", "acc-1", T0, new DateOnly(2026, 3, 1), 10m), T0));
    }
}
