using System.Diagnostics.Metrics;

namespace Collections.Worker.Infrastructure;

public sealed class CollectionsMetrics(IMeterFactory factory)
{
    public const string MeterName = "Collections";
    private readonly Meter _meter = factory.Create(MeterName);
    private Counter<long>? _messages, _duplicates, _actions;

    public void Message(string type) => (_messages ??= _meter.CreateCounter<long>("collections.messages")).Add(1, new KeyValuePair<string, object?>("type", type));
    public void Duplicate() => (_duplicates ??= _meter.CreateCounter<long>("collections.messages.duplicate")).Add(1);
    public void ActionSent(string type) => (_actions ??= _meter.CreateCounter<long>("collections.actions.sent")).Add(1, new KeyValuePair<string, object?>("type", type));
}
