using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Npgsql;

namespace OrderFlow.Consumer;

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

public enum HandleOutcome
{
    Applied,
    Duplicate,
    Rejected,
}

/// <summary>
/// Applies order events to positions idempotently.
/// The inbox insert and the position change commit in one transaction. A duplicate message id is ignored.
/// Events for one order can arrive in any order: a cancel that arrives before its placed event is recorded,
/// and the later placed event then does not change the position.
/// </summary>
public sealed partial class PositionProjection(ConsumerDbContext db, TimeProvider clock, ILogger<PositionProjection> logger)
{
    public const string ConsumerName = "orderflow.position-consumer";
    public const string Placed = "order.placed";
    public const string Cancelled = "order.cancelled";
    private const int MaxPayloadBytes = 256 * 1024;
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    [LoggerMessage(Level = LogLevel.Information, Message = "Applied {Type} message {MessageId} for order {OrderId}")]
    private partial void LogApplied(string type, Guid messageId, Guid orderId);

    [LoggerMessage(Level = LogLevel.Information, Message = "Duplicate delivery of message {MessageId} ignored")]
    private partial void LogDuplicate(Guid messageId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Rejected message {MessageId}: {Reason}")]
    private partial void LogRejected(string messageId, string reason);

    public async Task<HandleOutcome> HandleAsync(string? messageId, ReadOnlyMemory<byte> body, CancellationToken ct)
    {
        if (!Guid.TryParse(messageId, out var id))
        {
            LogRejected(messageId ?? "(none)", "missing or invalid message_id");
            return HandleOutcome.Rejected;
        }

        if (body.Length > MaxPayloadBytes)
        {
            LogRejected(id.ToString(), "payload too large");
            return HandleOutcome.Rejected;
        }

        OrderEvent? evt;
        try
        {
            evt = JsonSerializer.Deserialize<OrderEvent>(body.Span, JsonOptions);
        }
        catch (JsonException)
        {
            evt = null;
        }

        if (evt is null || evt.MessageId != id || evt.OrderId == Guid.Empty
            || (evt.Type != Placed && evt.Type != Cancelled)
            || string.IsNullOrEmpty(evt.AccountId) || string.IsNullOrEmpty(evt.Instrument)
            || (evt.Side != "Buy" && evt.Side != "Sell") || evt.Quantity <= 0)
        {
            LogRejected(id.ToString(), "payload is not a valid order event");
            return HandleOutcome.Rejected;
        }

        await using var tx = await db.Database.BeginTransactionAsync(ct);

        db.InboxMessages.Add(new InboxMessage { MessageId = id, Consumer = ConsumerName, ProcessedAt = clock.GetUtcNow() });
        try
        {
            await db.SaveChangesAsync(ct);
        }
        catch (DbUpdateException ex) when (ex.InnerException is PostgresException { SqlState: PostgresErrorCodes.UniqueViolation })
        {
            await tx.RollbackAsync(ct);
            db.ChangeTracker.Clear();
            LogDuplicate(id);
            return HandleOutcome.Duplicate;
        }

        var now = clock.GetUtcNow();
        // Lock the order row (or serialize on its key) so concurrent deliveries for the same order do not interleave.
        await db.Database.ExecuteSqlAsync($"SELECT pg_advisory_xact_lock({BitConverter.ToInt64(evt.OrderId.ToByteArray(), 0)})", ct);
        var order = await db.ConsumedOrders.FirstOrDefaultAsync(o => o.OrderId == evt.OrderId, ct);
        if (order is null)
        {
            order = new ConsumedOrder
            {
                OrderId = evt.OrderId,
                AccountId = evt.AccountId,
                Instrument = evt.Instrument,
                Side = evt.Side,
                Quantity = evt.Quantity,
                UpdatedAt = now,
            };
            db.ConsumedOrders.Add(order);
        }

        var signed = order.Side == "Buy" ? order.Quantity : -order.Quantity;
        decimal delta = 0;
        if (evt.Type == Placed && !order.PlacedApplied && !order.Cancelled)
        {
            order.PlacedApplied = true;
            delta = signed;
        }
        else if (evt.Type == Cancelled && !order.Cancelled)
        {
            order.Cancelled = true;
            if (order.PlacedApplied)
            {
                delta = -signed;
            }
        }

        order.UpdatedAt = now;
        if (delta != 0)
        {
            await ApplyDeltaAsync(order.AccountId, order.Instrument, delta, now, ct);
        }

        await db.SaveChangesAsync(ct);
        await tx.CommitAsync(ct);
        db.ChangeTracker.Clear();
        LogApplied(evt.Type, id, evt.OrderId);
        return HandleOutcome.Applied;
    }

    private async Task ApplyDeltaAsync(string account, string instrument, decimal delta, DateTimeOffset now, CancellationToken ct)
    {
        // Upsert so two orders for the same account and instrument cannot lose an update.
        await db.Database.ExecuteSqlAsync($@"
            INSERT INTO positions (""AccountId"", ""Instrument"", ""NetQuantity"", ""UpdatedAt"")
            VALUES ({account}, {instrument}, {delta}, {now})
            ON CONFLICT (""AccountId"", ""Instrument"")
            DO UPDATE SET ""NetQuantity"" = positions.""NetQuantity"" + EXCLUDED.""NetQuantity"", ""UpdatedAt"" = EXCLUDED.""UpdatedAt""
            ", ct);
    }
}
