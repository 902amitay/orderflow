using System.Data;
using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;
using Npgsql;
using OrderFlow.Api.Domain;
using OrderFlow.Api.Persistence;

namespace OrderFlow.Api.Orders;

public sealed class IdempotencyOptions
{
    public const string SectionName = "Idempotency";

    /// <summary>How long a stored key and its response are kept. After that the key may be used again.</summary>
    [System.ComponentModel.DataAnnotations.Range(1, 24 * 365)]
    public int RetentionHours { get; set; } = 24;

    [System.ComponentModel.DataAnnotations.Range(10, 86_400_000)]
    public int CleanupIntervalMs { get; set; } = 3_600_000;
}

public enum WriteOutcome
{
    Completed,
    Replayed,
    FingerprintMismatch,
    InFlight,
    NotFound,
    InvalidState,
}

/// <summary>Result of a write. <see cref="Body"/> is the stored JSON response for Completed and Replayed.</summary>
public sealed record WriteResult(WriteOutcome Outcome, int Status = 0, string? Body = null, string? Location = null);

/// <summary>
/// Write side of the API. Each write runs in one PostgreSQL transaction that stores
/// the idempotency key record, the order change and the outbox row together.
/// </summary>
public sealed class OrderService(OrderFlowDbContext db, TimeProvider clock, IOptions<IdempotencyOptions> idempotency)
{
    internal static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    public Task<WriteResult> PlaceAsync(ValidatedOrder request, string key, CancellationToken ct)
    {
        var fingerprint = OrderValidator.FingerprintPlace(request);
        return ExecuteIdempotentAsync(OrderValidator.PlaceScope, key, fingerprint, async now =>
        {
            var order = new Order
            {
                Id = Guid.NewGuid(),
                AccountId = request.AccountId,
                Instrument = request.Instrument,
                Side = request.Side,
                Quantity = request.Quantity,
                Price = request.Price,
                Status = OrderStatus.Accepted,
                CreatedAt = now,
            };
            db.Orders.Add(order);
            AddOutbox(order, OrderEventTypes.Placed, now);
            await Task.CompletedTask;
            return new WriteResult(WriteOutcome.Completed, StatusCodes.Status201Created, Serialize(order), $"/orders/{order.Id}");
        }, ct);
    }

    public Task<WriteResult> CancelAsync(Guid orderId, string key, CancellationToken ct)
    {
        var fingerprint = OrderValidator.FingerprintCancel(orderId);
        return ExecuteIdempotentAsync(OrderValidator.CancelScope(orderId), key, fingerprint, async now =>
        {
            var order = await db.Orders.FromSql($@"SELECT * FROM orders WHERE ""Id"" = {orderId} FOR UPDATE").FirstOrDefaultAsync(ct);
            if (order is null)
            {
                return new WriteResult(WriteOutcome.NotFound);
            }

            if (order.Status == OrderStatus.Cancelled)
            {
                return new WriteResult(WriteOutcome.InvalidState);
            }

            order.Status = OrderStatus.Cancelled;
            order.CancelledAt = now;
            AddOutbox(order, OrderEventTypes.Cancelled, now);
            return new WriteResult(WriteOutcome.Completed, StatusCodes.Status200OK, Serialize(order));
        }, ct);
    }

    public Task<Order?> GetAsync(Guid id, CancellationToken ct) =>
        db.Orders.AsNoTracking().FirstOrDefaultAsync(o => o.Id == id, ct);

    private async Task<WriteResult> ExecuteIdempotentAsync(
        string scope,
        string key,
        string fingerprint,
        Func<DateTimeOffset, Task<WriteResult>> action,
        CancellationToken ct)
    {
        var now = clock.GetUtcNow();
        await using var tx = await db.Database.BeginTransactionAsync(IsolationLevel.ReadCommitted, ct);

        // Serialize requests with the same key. A concurrent request does not wait: it gets 409 while this one is in flight.
        var lockKey = AdvisoryLockKey(scope, key);
        var acquired = await db.Database.SqlQuery<bool>($@"SELECT pg_try_advisory_xact_lock({lockKey}) AS ""Value""").SingleAsync(ct);
        if (!acquired)
        {
            return new WriteResult(WriteOutcome.InFlight);
        }

        var existing = await db.IdempotencyRecords.FirstOrDefaultAsync(r => r.Scope == scope && r.Key == key, ct);
        if (existing is not null)
        {
            if (existing.ExpiresAt > now)
            {
                await tx.RollbackAsync(ct);
                return existing.Fingerprint == fingerprint
                    ? new WriteResult(WriteOutcome.Replayed, existing.ResponseStatus, existing.ResponseBody, existing.ResponseLocation)
                    : new WriteResult(WriteOutcome.FingerprintMismatch);
            }

            db.IdempotencyRecords.Remove(existing);
            await db.SaveChangesAsync(ct);
        }

        var result = await action(now);
        if (result.Outcome != WriteOutcome.Completed)
        {
            // Nothing is stored for 404/409 outcomes, so the key can be retried later.
            await tx.RollbackAsync(ct);
            db.ChangeTracker.Clear();
            return result;
        }

        db.IdempotencyRecords.Add(new IdempotencyRecord
        {
            Scope = scope,
            Key = key,
            Fingerprint = fingerprint,
            ResponseStatus = result.Status,
            ResponseBody = result.Body!,
            ResponseLocation = result.Location,
            CreatedAt = now,
            ExpiresAt = now.AddHours(idempotency.Value.RetentionHours),
        });

        try
        {
            await db.SaveChangesAsync(ct);
            await tx.CommitAsync(ct);
        }
        catch (DbUpdateException ex) when (ex.InnerException is PostgresException { SqlState: PostgresErrorCodes.UniqueViolation })
        {
            // Should not happen while the advisory lock is held; kept as a safety net.
            await tx.RollbackAsync(CancellationToken.None);
            db.ChangeTracker.Clear();
            return new WriteResult(WriteOutcome.InFlight);
        }

        db.ChangeTracker.Clear();
        return result;
    }

    private void AddOutbox(Order order, string type, DateTimeOffset now)
    {
        var messageId = Guid.NewGuid();
        var evt = new OrderEvent(messageId, type, now, order.Id, order.AccountId, order.Instrument, order.Side.ToString(), order.Quantity, order.Price);
        db.OutboxMessages.Add(new OutboxMessage
        {
            Id = messageId,
            AggregateId = order.Id,
            Type = type,
            RoutingKey = type,
            Payload = JsonSerializer.Serialize(evt, JsonOptions),
            OccurredAt = now,
            Status = OutboxStatus.Pending,
            NextAttemptAt = now,
        });
    }

    private static string Serialize(Order order) => JsonSerializer.Serialize(OrderResponse.From(order), JsonOptions);

    /// <summary>64-bit advisory lock id from the first 8 bytes of SHA-256(scope|key).</summary>
    internal static long AdvisoryLockKey(string scope, string key)
    {
        var hash = System.Security.Cryptography.SHA256.HashData(System.Text.Encoding.UTF8.GetBytes(scope + "|" + key));
        return BitConverter.ToInt64(hash, 0);
    }
}

/// <summary>Deletes expired idempotency keys periodically.</summary>
public sealed partial class IdempotencyCleanupService(
    IServiceScopeFactory scopes,
    IOptions<IdempotencyOptions> options,
    TimeProvider clock,
    ILogger<IdempotencyCleanupService> logger) : BackgroundService
{
    [LoggerMessage(Level = LogLevel.Information, Message = "Deleted {Count} expired idempotency keys")]
    private partial void LogDeleted(int count);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Idempotency key cleanup failed")]
    private partial void LogFailed(Exception ex);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await DeleteExpiredAsync(stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                LogFailed(ex);
            }

            try
            {
                await Task.Delay(TimeSpan.FromMilliseconds(options.Value.CleanupIntervalMs), clock, stoppingToken);
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }
    }

    public async Task<int> DeleteExpiredAsync(CancellationToken ct)
    {
        await using var scope = scopes.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OrderFlowDbContext>();
        var now = clock.GetUtcNow();
        var deleted = await db.IdempotencyRecords.Where(r => r.ExpiresAt <= now).ExecuteDeleteAsync(ct);
        if (deleted > 0)
        {
            LogDeleted(deleted);
        }

        return deleted;
    }
}
