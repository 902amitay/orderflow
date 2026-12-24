using OrderFlow.Api.Domain;

namespace OrderFlow.Api.Orders;

public sealed record OrderResponse(
    Guid Id,
    string AccountId,
    string Instrument,
    string Side,
    decimal Quantity,
    decimal Price,
    string Status,
    DateTimeOffset CreatedAt,
    DateTimeOffset? CancelledAt)
{
    public static OrderResponse From(Order o) => new(
        o.Id, o.AccountId, o.Instrument, o.Side.ToString(), o.Quantity, o.Price, o.Status.ToString(), o.CreatedAt, o.CancelledAt);
}

/// <summary>Event written to the outbox and published to RabbitMQ.</summary>
public sealed record OrderEvent(
    Guid MessageId,
    string Type,
    DateTimeOffset OccurredAt,
    Guid OrderId,
    string AccountId,
    string Instrument,
    string Side,
    decimal Quantity,
    decimal Price);

public static class OrderEventTypes
{
    public const string Placed = "order.placed";
    public const string Cancelled = "order.cancelled";
}
