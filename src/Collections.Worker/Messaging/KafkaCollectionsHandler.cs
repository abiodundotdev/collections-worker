using System.Text.Json;
using Collections.Domain;

namespace Collections.Worker.Messaging;

/// <summary>loan.status-changed as published by the servicing system.</summary>
public sealed record LoanStatusChanged(Guid LoanId, string Status, int DaysPastDue, decimal AmountOverdue, string Currency, DateTimeOffset At);

/// <summary>collections.promises as published by the call-centre and customer apps.</summary>
public sealed record PromiseMade(string PromiseId, Guid LoanId, DateOnly PromisedBy, decimal Amount, DateTimeOffset At);

/// <summary>
/// Maps Kafka events to collections messages (the account is the loan) and hands them to CollectionsHandler.
/// Message ids are derived from the event content (loan, status, days past due), so a redelivered or re-published
/// event is recognised by the inbox. Invalid messages cannot be fixed by retrying, so they go to the dead-letter topic.
/// </summary>
public sealed class KafkaCollectionsHandler(CollectionsHandler handler, IConfiguration config) : IMessageHandler
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web);

    public async Task HandleAsync(string topic, string key, string payload, CancellationToken ct)
    {
        CollectionsMessage message;
        if (topic == (config["Kafka:Topics:LoanStatus"] ?? "loan.status-changed"))
        {
            var e = JsonSerializer.Deserialize<LoanStatusChanged>(payload, Json) ?? throw new NonRetryableMessageException("Empty message");
            message = new AccountStatusChanged($"status:{e.LoanId}:{e.Status}:{e.DaysPastDue}", e.LoanId.ToString(), e.At, e.DaysPastDue, e.AmountOverdue, e.Currency);
        }
        else if (topic == (config["Kafka:Topics:Promises"] ?? "collections.promises"))
        {
            var p = JsonSerializer.Deserialize<PromiseMade>(payload, Json) ?? throw new NonRetryableMessageException("Empty message");
            message = new PromiseToPayMade($"promise:{p.PromiseId}", p.LoanId.ToString(), p.At, p.PromisedBy, p.Amount);
        }
        else throw new NonRetryableMessageException($"Unexpected topic {topic}");

        if (await handler.HandleAsync(message, ct) == HandleResult.Invalid)
            throw new NonRetryableMessageException($"Message {message.MessageId} failed validation");
    }
}

/// <summary>
/// Sends actions to collections.actions, keyed by account, for the services that carry them out: SMS, the
/// call-centre task queue, the device-lock service and the agency referral integration.
/// </summary>
public sealed class KafkaActionGateway(IEventProducer producer, IConfiguration config) : IActionGateway
{
    private static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web) { Converters = { new System.Text.Json.Serialization.JsonStringEnumConverter() } };

    public Task SendAsync(Infrastructure.PendingAction a, CancellationToken ct) =>
        producer.ProduceAsync(config["Kafka:Topics:Actions"] ?? "collections.actions", a.AccountId,
            JsonSerializer.Serialize(new { actionId = a.Id, a.CaseId, a.AccountId, a.Type, a.Reason, a.CreatedAt }, Json),
            DeterministicId(a.Id), $"collections.{a.Type}", ct);

    /// <summary>Same action, same event id on every retry, so downstream services can de-duplicate.</summary>
    private static Guid DeterministicId(long actionId)
    {
        var bytes = new byte[16];
        BitConverter.GetBytes(actionId).CopyTo(bytes, 0);
        "COLLECTN"u8.ToArray().CopyTo(bytes, 8);
        return new Guid(bytes);
    }
}
