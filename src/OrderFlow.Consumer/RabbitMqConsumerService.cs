using System.ComponentModel.DataAnnotations;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;

namespace OrderFlow.Consumer;

public sealed class RabbitMqOptions
{
    public const string SectionName = "RabbitMQ";

    [Required]
    public string Uri { get; set; } = string.Empty;
    public string Exchange { get; set; } = "orderflow.events";
    public string ConsumerQueue { get; set; } = "orderflow.order-events";
    public string DeadLetterExchange { get; set; } = "orderflow.events.dlx";
    public string DeadLetterQueue { get; set; } = "orderflow.order-events.dlq";
}

public sealed class ConsumerOptions
{
    public const string SectionName = "Consumer";

    [Range(50, 600_000)]
    public int PollIntervalMs { get; set; } = 500;

    [Range(1, 1000)]
    public ushort Prefetch { get; set; } = 10;
}

public static class RabbitMqTopology
{
    public static async Task DeclareAsync(IChannel channel, RabbitMqOptions o, CancellationToken ct)
    {
        await channel.ExchangeDeclareAsync(o.Exchange, ExchangeType.Topic, durable: true, autoDelete: false, cancellationToken: ct);
        await channel.ExchangeDeclareAsync(o.DeadLetterExchange, ExchangeType.Fanout, durable: true, autoDelete: false, cancellationToken: ct);
        await channel.QueueDeclareAsync(o.DeadLetterQueue, durable: true, exclusive: false, autoDelete: false, cancellationToken: ct);
        await channel.QueueBindAsync(o.DeadLetterQueue, o.DeadLetterExchange, string.Empty, cancellationToken: ct);

        var args = new Dictionary<string, object?> { ["x-dead-letter-exchange"] = o.DeadLetterExchange };
        await channel.QueueDeclareAsync(o.ConsumerQueue, durable: true, exclusive: false, autoDelete: false, arguments: args, cancellationToken: ct);
        await channel.QueueBindAsync(o.ConsumerQueue, o.Exchange, "order.*", cancellationToken: ct);
    }
}

/// <summary>
/// Reads order events from the queue. A message is acknowledged only after its database transaction commits.
/// Invalid messages are rejected without requeue and routed to the dead-letter queue.
/// If processing fails (for example the database is down), the message is not acknowledged; closing the channel
/// returns it to the queue, and it is retried after reconnecting.
/// </summary>
public sealed partial class RabbitMqConsumerService(
    IServiceScopeFactory scopes,
    IOptions<RabbitMqOptions> rabbit,
    IOptions<ConsumerOptions> options,
    TimeProvider clock,
    ILogger<RabbitMqConsumerService> logger) : BackgroundService
{
    [LoggerMessage(Level = LogLevel.Warning, Message = "Consumer lost its RabbitMQ connection or failed to process a delivery; reconnecting")]
    private partial void LogReconnect(Exception ex);

    [LoggerMessage(Level = LogLevel.Warning, Message = "Message {MessageId} rejected and dead-lettered")]
    private partial void LogDeadLettered(string messageId);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await RunAsync(stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                LogReconnect(ex);
            }

            try
            {
                await Task.Delay(TimeSpan.FromSeconds(3), clock, stoppingToken);
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }
    }

    private async Task RunAsync(CancellationToken ct)
    {
        var factory = new ConnectionFactory { Uri = new Uri(rabbit.Value.Uri), AutomaticRecoveryEnabled = true, ClientProvidedName = "orderflow-consumer" };
        await using var connection = await factory.CreateConnectionAsync(ct);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: ct);
        await RabbitMqTopology.DeclareAsync(channel, rabbit.Value, ct);
        await channel.BasicQosAsync(0, options.Value.Prefetch, global: false, cancellationToken: ct);

        var poll = TimeSpan.FromMilliseconds(options.Value.PollIntervalMs);
        while (!ct.IsCancellationRequested && channel.IsOpen)
        {
            var delivery = await channel.BasicGetAsync(rabbit.Value.ConsumerQueue, autoAck: false, cancellationToken: ct);
            if (delivery is null)
            {
                await Task.Delay(poll, clock, ct);
                continue;
            }

            HandleOutcome outcome;
            await using (var scope = scopes.CreateAsyncScope())
            {
                var projection = scope.ServiceProvider.GetRequiredService<PositionProjection>();
                outcome = await projection.HandleAsync(delivery.BasicProperties.MessageId, delivery.Body, ct);
            }

            if (outcome == HandleOutcome.Rejected)
            {
                LogDeadLettered(delivery.BasicProperties.MessageId ?? "(none)");
                await channel.BasicRejectAsync(delivery.DeliveryTag, requeue: false, cancellationToken: ct);
            }
            else
            {
                await channel.BasicAckAsync(delivery.DeliveryTag, multiple: false, cancellationToken: ct);
            }
        }
    }
}
