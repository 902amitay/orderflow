using RabbitMQ.Client;

namespace OrderFlow.Api.Messaging;

/// <summary>Declares the exchange, queues and bindings. Declarations are idempotent.</summary>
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

    public static ConnectionFactory CreateFactory(RabbitMqOptions o) => new()
    {
        Uri = new Uri(o.Uri),
        AutomaticRecoveryEnabled = true,
        ClientProvidedName = "orderflow-api",
    };
}
