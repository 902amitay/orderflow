using System.ComponentModel.DataAnnotations;

namespace OrderFlow.Api.Messaging;

public sealed class RabbitMqOptions
{
    public const string SectionName = "RabbitMQ";

    /// <summary>AMQP URI, for example amqp://user:password@localhost:5672/. Supply via environment variable.</summary>
    [Required]
    public string Uri { get; set; } = string.Empty;

    public string Exchange { get; set; } = "orderflow.events";

    public string ConsumerQueue { get; set; } = "orderflow.order-events";

    public string DeadLetterExchange { get; set; } = "orderflow.events.dlx";

    public string DeadLetterQueue { get; set; } = "orderflow.order-events.dlq";
}

public sealed class OutboxOptions
{
    public const string SectionName = "Outbox";

    public bool Enabled { get; set; } = true;

    [Range(1, 500)]
    public int BatchSize { get; set; } = 20;

    [Range(50, 600_000)]
    public int PollIntervalMs { get; set; } = 1000;

    /// <summary>How long a claimed batch stays reserved for one dispatcher instance.</summary>
    [Range(5, 3600)]
    public int LeaseSeconds { get; set; } = 60;

    [Range(1, 100)]
    public int MaxAttempts { get; set; } = 10;

    [Range(100, 3_600_000)]
    public int BaseRetryDelayMs { get; set; } = 1000;

    [Range(1000, 86_400_000)]
    public int MaxRetryDelayMs { get; set; } = 300_000;

    [Range(1, 300)]
    public int PublishTimeoutSeconds { get; set; } = 10;

    /// <summary>
    /// Test-only: wait this many milliseconds after the publisher confirm and before marking the row
    /// published, so a test can kill the relay in that window. Honored only in the Development environment;
    /// ignored with a warning elsewhere.
    /// </summary>
    [Range(0, 600_000)]
    public int TestOnlyDelayAfterPublishMs { get; set; }
}
