using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;
using OrderFlow.Api.Domain;
using OrderFlow.Api.Persistence;

namespace OrderFlow.Api.Messaging;

/// <summary>
/// Polls the outbox and publishes pending messages to RabbitMQ.
/// Rows are claimed with a lease (FOR UPDATE SKIP LOCKED), so several instances can run side by side.
/// Delivery is at-least-once: a crash after the broker confirms but before the row is marked published
/// leads to a redelivery once the lease expires. Consumers must be idempotent.
/// </summary>
public sealed partial class OutboxDispatcher(
    IServiceScopeFactory scopes,
    IEventPublisher publisher,
    IOptions<OutboxOptions> options,
    TimeProvider clock,
    IHostEnvironment environment,
    ILogger<OutboxDispatcher> logger) : BackgroundService
{
    private readonly Guid _instanceId = Guid.NewGuid();

    [LoggerMessage(Level = LogLevel.Information, Message = "Outbox dispatcher started (instance {InstanceId})")]
    private partial void LogStarted(Guid instanceId);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Publishing outbox message {MessageId} failed (attempt {Attempts})")]
    private partial void LogPublishFailed(Exception ex, Guid messageId, int attempts);

    [LoggerMessage(Level = LogLevel.Error, Message = "Outbox message {MessageId} moved to Failed after {Attempts} attempts")]
    private partial void LogGaveUp(Guid messageId, int attempts);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Outbox:TestOnlyDelayAfterPublishMs is {DelayMs} but is ignored because the environment is {EnvironmentName}, not Development")]
    private partial void LogTestDelayIgnored(int delayMs, string environmentName);

    [LoggerMessage(Level = LogLevel.Error, Message = "Outbox dispatch iteration failed")]
    private partial void LogIterationFailed(Exception ex);

    /// <summary>The test-only delay applies only in Development; elsewhere it is ignored.</summary>
    private int TestDelayMs
    {
        get
        {
            var delay = options.Value.TestOnlyDelayAfterPublishMs;
            return delay > 0 && environment.IsDevelopment() ? delay : 0;
        }
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (options.Value.TestOnlyDelayAfterPublishMs > 0 && !environment.IsDevelopment())
        {
            LogTestDelayIgnored(options.Value.TestOnlyDelayAfterPublishMs, environment.EnvironmentName);
        }

        LogStarted(_instanceId);
        var interval = TimeSpan.FromMilliseconds(options.Value.PollIntervalMs);
        while (!stoppingToken.IsCancellationRequested)
        {
            var processed = 0;
            try
            {
                processed = await DispatchBatchAsync(stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                LogIterationFailed(ex);
            }

            if (processed < options.Value.BatchSize)
            {
                try
                {
                    await Task.Delay(interval, clock, stoppingToken);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        }
    }

    /// <summary>Claims and processes one batch. Returns the number of messages claimed.</summary>
    public async Task<int> DispatchBatchAsync(CancellationToken ct)
    {
        var o = options.Value;
        await using var scope = scopes.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OrderFlowDbContext>();

        var claimed = await ClaimAsync(db, o, ct);
        foreach (var m in claimed)
        {
            try
            {
                await publisher.PublishAsync(new OutgoingEvent(m.Id, m.Type, m.RoutingKey, m.Payload, m.OccurredAt), ct);
                if (TestDelayMs > 0)
                {
                    // Test-only window: lets a test kill this process after the broker confirmed the
                    // message and before the row is marked published. Default is 0 (no delay).
                    await Task.Delay(TimeSpan.FromMilliseconds(TestDelayMs), clock, ct);
                }

                m.Status = OutboxStatus.Published;
                m.PublishedAt = clock.GetUtcNow();
                m.LastError = null;
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                // Leave the lease; it expires and another pass retries.
                throw;
            }
            catch (Exception ex)
            {
                m.Attempts++;
                m.LastError = Truncate(ex.GetType().Name + ": " + ex.Message, 500);
                LogPublishFailed(ex, m.Id, m.Attempts);
                if (m.Attempts >= o.MaxAttempts)
                {
                    m.Status = OutboxStatus.Failed;
                    LogGaveUp(m.Id, m.Attempts);
                }
                else
                {
                    m.NextAttemptAt = clock.GetUtcNow() + OutboxRetryPolicy.NextDelay(
                        m.Attempts,
                        TimeSpan.FromMilliseconds(o.BaseRetryDelayMs),
                        TimeSpan.FromMilliseconds(o.MaxRetryDelayMs));
                }
            }

            m.LockedUntil = null;
            m.LockOwner = null;
            await db.SaveChangesAsync(CancellationToken.None);
        }

        return claimed.Count;
    }

    private async Task<List<OutboxMessage>> ClaimAsync(OrderFlowDbContext db, OutboxOptions o, CancellationToken ct)
    {
        var now = clock.GetUtcNow();
        var leaseUntil = now.AddSeconds(o.LeaseSeconds);
        await using var tx = await db.Database.BeginTransactionAsync(ct);
        var rows = await db.OutboxMessages
            .FromSql($"""
                SELECT * FROM outbox_messages
                WHERE "Status" = 'Pending'
                  AND "NextAttemptAt" <= {now}
                  AND ("LockedUntil" IS NULL OR "LockedUntil" < {now})
                ORDER BY "OccurredAt", "Id"
                LIMIT {o.BatchSize}
                FOR UPDATE SKIP LOCKED
                """)
            .ToListAsync(ct);

        foreach (var r in rows)
        {
            r.LockedUntil = leaseUntil;
            r.LockOwner = _instanceId;
        }

        await db.SaveChangesAsync(ct);
        await tx.CommitAsync(ct);
        return rows;
    }

    private static string Truncate(string s, int max) => s.Length <= max ? s : s[..max];
}

