namespace OrderFlow.Api.Messaging;

public sealed record OutgoingEvent(Guid MessageId, string Type, string RoutingKey, string Payload, DateTimeOffset OccurredAt);

/// <summary>Publishes an event and completes only after the broker has confirmed it.</summary>
public interface IEventPublisher
{
    Task PublishAsync(OutgoingEvent message, CancellationToken ct);
}
