using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using OrderFlow.Api.Domain;

namespace OrderFlow.Api.Persistence;

/// <summary>
/// Reports Degraded when outbox rows are in the Failed state, so failed deliveries are visible at /health/outbox.
/// Degraded still returns HTTP 200: the API can keep accepting orders.
/// </summary>
public sealed class OutboxHealthCheck(OrderFlowDbContext db) : IHealthCheck
{
    public async Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        try
        {
            var failed = await db.OutboxMessages.CountAsync(m => m.Status == OutboxStatus.Failed, cancellationToken);
            var pending = await db.OutboxMessages.CountAsync(m => m.Status == OutboxStatus.Pending, cancellationToken);
            var data = new Dictionary<string, object> { ["failed"] = failed, ["pending"] = pending };
            return failed > 0
                ? HealthCheckResult.Degraded($"{failed} outbox message(s) failed after all retries.", data: data)
                : HealthCheckResult.Healthy(data: data);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            return HealthCheckResult.Unhealthy("Outbox check failed.", ex);
        }
    }
}
