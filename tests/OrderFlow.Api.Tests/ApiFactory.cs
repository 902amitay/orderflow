extern alias consumer;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using OrderFlow.Api.Messaging;

namespace OrderFlow.Api.Tests;

public sealed class ApiFactory : WebApplicationFactory<Program>
{
    public required string ConnectionString { get; init; }
    public string? ApiKey { get; init; }
    public bool OutboxEnabled { get; init; } = true;
    public string? RabbitMqUri { get; init; }
    public int LeaseSeconds { get; init; } = 60;
    public int RetentionHours { get; init; } = 24;
    public IOutboxCrashPoint? CrashPoint { get; init; }
    public string Suffix { get; init; } = Guid.NewGuid().ToString("N")[..8];

    public string Exchange => $"orderflow.test.{Suffix}";
    public string Queue => $"orderflow.test.{Suffix}.q";
    public string Dlx => $"orderflow.test.{Suffix}.dlx";
    public string Dlq => $"orderflow.test.{Suffix}.dlq";

    protected override void ConfigureWebHost(IWebHostBuilder builder)
    {
        builder.UseEnvironment("Development");
        builder.UseSetting("ConnectionStrings:OrderFlow", ConnectionString);
        builder.UseSetting("RabbitMQ:Uri", RabbitMqUri ?? Infra.RabbitMq ?? "amqp://127.0.0.1:1/");
        builder.UseSetting("RabbitMQ:Exchange", Exchange);
        builder.UseSetting("RabbitMQ:ConsumerQueue", Queue);
        builder.UseSetting("RabbitMQ:DeadLetterExchange", Dlx);
        builder.UseSetting("RabbitMQ:DeadLetterQueue", Dlq);
        builder.UseSetting("Outbox:Enabled", OutboxEnabled ? "true" : "false");
        builder.UseSetting("Outbox:PollIntervalMs", "200");
        builder.UseSetting("Outbox:BaseRetryDelayMs", "200");
        builder.UseSetting("Outbox:PublishTimeoutSeconds", "3");
        builder.UseSetting("Outbox:LeaseSeconds", LeaseSeconds.ToString(System.Globalization.CultureInfo.InvariantCulture));
        builder.UseSetting("Idempotency:RetentionHours", RetentionHours.ToString(System.Globalization.CultureInfo.InvariantCulture));
        builder.UseSetting("Idempotency:CleanupIntervalMs", "3600000");
        if (ApiKey is not null)
        {
            builder.UseSetting("Auth:ApiKey", ApiKey);
        }

        if (CrashPoint is not null)
        {
            builder.ConfigureServices(s => s.AddSingleton(CrashPoint));
        }
    }

    public HttpClient CreateAuthorizedClient()
    {
        var client = CreateClient();
        if (ApiKey is not null)
        {
            client.DefaultRequestHeaders.Add("X-Api-Key", ApiKey);
        }

        return client;
    }
}

public sealed class ConsumerFactory : WebApplicationFactory<consumer::OrderFlow.Consumer.ConsumerDbContext>
{
    public required string ConnectionString { get; init; }
    public required string Suffix { get; init; }

    protected override void ConfigureWebHost(IWebHostBuilder builder)
    {
        builder.UseEnvironment("Development");
        builder.UseSetting("ConnectionStrings:OrderFlow", ConnectionString);
        builder.UseSetting("RabbitMQ:Uri", Infra.RabbitMq ?? "amqp://127.0.0.1:1/");
        builder.UseSetting("RabbitMQ:Exchange", $"orderflow.test.{Suffix}");
        builder.UseSetting("RabbitMQ:ConsumerQueue", $"orderflow.test.{Suffix}.q");
        builder.UseSetting("RabbitMQ:DeadLetterExchange", $"orderflow.test.{Suffix}.dlx");
        builder.UseSetting("RabbitMQ:DeadLetterQueue", $"orderflow.test.{Suffix}.dlq");
        builder.UseSetting("Consumer:PollIntervalMs", "100");
    }
}
