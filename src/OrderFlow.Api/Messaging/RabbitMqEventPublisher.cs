using System.Text;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;

namespace OrderFlow.Api.Messaging;

/// <summary>
/// Publishes persistent messages with publisher confirms and <c>mandatory</c> routing.
/// A nack, a basic.return (unroutable) or a timeout surfaces as an exception, so the outbox row is not marked published.
/// </summary>
public sealed partial class RabbitMqEventPublisher(IOptions<RabbitMqOptions> options, IOptions<OutboxOptions> outbox, ILogger<RabbitMqEventPublisher> logger)
    : IEventPublisher, IAsyncDisposable
{
    private readonly SemaphoreSlim _gate = new(1, 1);
    private IConnection? _connection;
    private IChannel? _channel;

    [LoggerMessage(Level = LogLevel.Information, Message = "Connected to RabbitMQ and declared topology")]
    private partial void LogConnected();

    public async Task PublishAsync(OutgoingEvent message, CancellationToken ct)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
        timeout.CancelAfter(TimeSpan.FromSeconds(outbox.Value.PublishTimeoutSeconds));

        await _gate.WaitAsync(timeout.Token);
        try
        {
            var channel = await GetChannelAsync(timeout.Token);
            var props = new BasicProperties
            {
                Persistent = true,
                ContentType = "application/json",
                MessageId = message.MessageId.ToString(),
                Type = message.Type,
                Timestamp = new AmqpTimestamp(message.OccurredAt.ToUnixTimeSeconds()),
            };

            try
            {
                await channel.BasicPublishAsync(
                    options.Value.Exchange,
                    message.RoutingKey,
                    mandatory: true,
                    basicProperties: props,
                    body: Encoding.UTF8.GetBytes(message.Payload),
                    cancellationToken: timeout.Token);
            }
            catch
            {
                await ResetAsync();
                throw;
            }
        }
        finally
        {
            _gate.Release();
        }
    }

    private async Task<IChannel> GetChannelAsync(CancellationToken ct)
    {
        if (_channel is { IsOpen: true })
        {
            return _channel;
        }

        await ResetAsync();
        _connection = await RabbitMqTopology.CreateFactory(options.Value).CreateConnectionAsync(ct);
        _channel = await _connection.CreateChannelAsync(
            new CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true),
            ct);
        await RabbitMqTopology.DeclareAsync(_channel, options.Value, ct);
        LogConnected();
        return _channel;
    }

    private async Task ResetAsync()
    {
        if (_channel is not null)
        {
            await SafeDisposeAsync(_channel);
            _channel = null;
        }

        if (_connection is not null)
        {
            await SafeDisposeAsync(_connection);
            _connection = null;
        }
    }

    private static async Task SafeDisposeAsync(IAsyncDisposable d)
    {
        try
        {
            await d.DisposeAsync();
        }
        catch (Exception ex) when (ex is not OutOfMemoryException)
        {
            // Disposal of an already broken connection can fail; ignore.
        }
    }

    public async ValueTask DisposeAsync()
    {
        await ResetAsync();
        _gate.Dispose();
    }
}
