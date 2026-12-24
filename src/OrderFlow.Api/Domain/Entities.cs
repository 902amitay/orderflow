namespace OrderFlow.Api.Domain;

public enum OrderSide
{
    Buy = 0,
    Sell = 1,
}

public enum OrderStatus
{
    Accepted = 0,
    Cancelled = 1,
}

public sealed class Order
{
    public Guid Id { get; set; }
    public string AccountId { get; set; } = string.Empty;
    public string Instrument { get; set; } = string.Empty;
    public OrderSide Side { get; set; }
    public decimal Quantity { get; set; }
    public decimal Price { get; set; }
    public OrderStatus Status { get; set; }
    public DateTimeOffset CreatedAt { get; set; }
    public DateTimeOffset? CancelledAt { get; set; }
}

/// <summary>
/// Stored result of a write request identified by an <c>Idempotency-Key</c>.
/// The row is inserted in the same transaction as the order change and its outbox row,
/// so it only becomes visible to other requests when that transaction commits.
/// </summary>
public sealed class IdempotencyRecord
{
    /// <summary>Scopes the key to one operation, for example <c>POST /orders</c>.</summary>
    public string Scope { get; set; } = string.Empty;
    public string Key { get; set; } = string.Empty;

    /// <summary>SHA-256 fingerprint of the request (operation, target and normalized body).</summary>
    public string Fingerprint { get; set; } = string.Empty;

    public int ResponseStatus { get; set; }
    public string ResponseBody { get; set; } = string.Empty;
    public string? ResponseLocation { get; set; }
    public DateTimeOffset CreatedAt { get; set; }
    public DateTimeOffset ExpiresAt { get; set; }
}

public enum OutboxStatus
{
    Pending = 0,
    Published = 1,
    Failed = 2,
}

/// <summary>Transactional outbox row. Written in the same transaction as the order change it describes.</summary>
public sealed class OutboxMessage
{
    public Guid Id { get; set; }
    public Guid AggregateId { get; set; }
    public string Type { get; set; } = string.Empty;
    public string RoutingKey { get; set; } = string.Empty;
    public string Payload { get; set; } = string.Empty;
    public DateTimeOffset OccurredAt { get; set; }
    public OutboxStatus Status { get; set; }
    public int Attempts { get; set; }
    public DateTimeOffset NextAttemptAt { get; set; }

    /// <summary>Lease held by the relay instance that claimed the row ("in progress"). An expired lease makes the row claimable again.</summary>
    public DateTimeOffset? LockedUntil { get; set; }
    public Guid? LockOwner { get; set; }
    public DateTimeOffset? PublishedAt { get; set; }
    public string? LastError { get; set; }
}
