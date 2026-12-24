namespace OrderFlow.Api.Domain;

/// <summary>Exponential backoff for outbox publish retries.</summary>
public static class OutboxRetryPolicy
{
    /// <summary>
    /// Delay before the next attempt after <paramref name="attempts"/> failed attempts:
    /// base * 2^(attempts-1), capped at <paramref name="maxDelay"/>.
    /// </summary>
    public static TimeSpan NextDelay(int attempts, TimeSpan baseDelay, TimeSpan maxDelay)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(attempts, 1);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(baseDelay, TimeSpan.Zero);

        var factor = Math.Pow(2, Math.Min(attempts - 1, 30));
        var ms = baseDelay.TotalMilliseconds * factor;
        return ms >= maxDelay.TotalMilliseconds ? maxDelay : TimeSpan.FromMilliseconds(ms);
    }
}
