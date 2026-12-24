extern alias consumer;
using Testcontainers.RabbitMq;
using System.Net;
using System.Text;
using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using OrderFlow.Api.Domain;
using OrderFlow.Api.Messaging;
using consumer::OrderFlow.Consumer;
using RabbitMQ.Client;

namespace OrderFlow.Api.Tests;

[Collection(ContainersGroup.Name)]
public class MessagingIntegrationTests
{
    /// <summary>Exchange and queue names unique to one test, for API and consumer processes.</summary>
    internal static Dictionary<string, string> TopologyEnv(string suffix) => new()
    {
        ["RabbitMQ__Exchange"] = $"orderflow.test.{suffix}",
        ["RabbitMQ__ConsumerQueue"] = $"orderflow.test.{suffix}.q",
        ["RabbitMQ__DeadLetterExchange"] = $"orderflow.test.{suffix}.dlx",
        ["RabbitMQ__DeadLetterQueue"] = $"orderflow.test.{suffix}.dlq",
        ["Outbox__PollIntervalMs"] = "200",
        ["Outbox__BaseRetryDelayMs"] = "200",
        ["Outbox__PublishTimeoutSeconds"] = "3",
        ["Consumer__PollIntervalMs"] = "100",
    };

    private const string Body = """
        {"accountId":"ACC-9","instrument":"XYZ","side":"Buy","quantity":4,"price":2.5}
        """;

    internal static async Task<T> EventuallyAsync<T>(Func<Task<T?>> probe, TimeSpan timeout) where T : class
    {
        var deadline = DateTime.UtcNow + timeout;
        while (true)
        {
            var value = await probe();
            if (value is not null)
            {
                return value;
            }

            if (DateTime.UtcNow > deadline)
            {
                throw new TimeoutException("Condition not met in time.");
            }

            await Task.Delay(150);
        }
    }

    internal static async Task<bool> EventuallyTrueAsync(Func<Task<bool>> probe, TimeSpan timeout)
    {
        var deadline = DateTime.UtcNow + timeout;
        while (!await probe())
        {
            if (DateTime.UtcNow > deadline)
            {
                return false;
            }

            await Task.Delay(150);
        }

        return true;
    }

    private static async Task<Guid> PlaceAsync(HttpClient client, string key, string body = Body)
    {
        var response = await client.SendAsync(OrdersApiTests.Post("/orders", body, key));
        Assert.Equal(HttpStatusCode.Created, response.StatusCode);
        return JsonDocument.Parse(await response.Content.ReadAsStringAsync()).RootElement.GetProperty("id").GetGuid();
    }

    private static async Task<decimal?> PositionAsync(string cs, string account, string instrument)
    {
        await using var db = Infra.OpenConsumerDb(cs);
        var p = await db.Positions.AsNoTracking().FirstOrDefaultAsync(x => x.AccountId == account && x.Instrument == instrument);
        return p?.NetQuantity;
    }

    private static async Task<IConnection> ConnectAsync() =>
        await new ConnectionFactory { Uri = new Uri(Infra.RabbitMq) }.CreateConnectionAsync();

    [Trait("Category", "Integration")]
    [Fact]
    public async Task Order_flows_from_api_through_outbox_and_rabbitmq_to_the_position_consumer()
    {
        var cs = await Infra.CreateDatabaseAsync();
        await using var api = new ApiFactory { ConnectionString = cs };
        await using var consumer = new ConsumerFactory { ConnectionString = cs, Suffix = api.Suffix };
        _ = consumer.CreateClient();
        using var client = api.CreateAuthorizedClient();

        var orderId = await PlaceAsync(client, "m-1");

        var published = await EventuallyAsync(async () =>
        {
            await using var db = Infra.OpenDb(cs);
            return await db.OutboxMessages.AsNoTracking().FirstOrDefaultAsync(m => m.AggregateId == orderId && m.Status == OutboxStatus.Published);
        }, TimeSpan.FromSeconds(30));
        Assert.NotNull(published.PublishedAt);

        Assert.True(await EventuallyTrueAsync(async () => await PositionAsync(cs, "ACC-9", "XYZ") == 4m, TimeSpan.FromSeconds(30)));
        await using var cdb = Infra.OpenConsumerDb(cs);
        Assert.Equal(1, await cdb.InboxMessages.CountAsync(m => m.MessageId == published.Id));
    }

    [Trait("Category", "Integration")]
    [Fact]
    public async Task Relay_stopped_then_order_placed_then_relay_started_event_arrives()
    {
        var cs = await Infra.CreateDatabaseAsync();
        var suffix = Guid.NewGuid().ToString("N")[..8];
        Guid orderId;
        await using (var stopped = new ApiFactory { ConnectionString = cs, OutboxEnabled = false, Suffix = suffix })
        {
            using var client = stopped.CreateAuthorizedClient();
            orderId = await PlaceAsync(client, "m-stopped");
            await Task.Delay(1000);
            await using var db = Infra.OpenDb(cs);
            var row = await db.OutboxMessages.AsNoTracking().SingleAsync(m => m.AggregateId == orderId);
            Assert.Equal(OutboxStatus.Pending, row.Status);
        }

        await using var consumer = new ConsumerFactory { ConnectionString = cs, Suffix = suffix };
        _ = consumer.CreateClient();
        await using var started = new ApiFactory { ConnectionString = cs, Suffix = suffix };
        _ = started.CreateClient();

        Assert.True(await EventuallyTrueAsync(async () => await PositionAsync(cs, "ACC-9", "XYZ") == 4m, TimeSpan.FromSeconds(30)));
        await using var check = Infra.OpenDb(cs);
        Assert.Equal(OutboxStatus.Published, (await check.OutboxMessages.AsNoTracking().SingleAsync(m => m.AggregateId == orderId)).Status);
    }

    [Trait("Category", "Integration")]
    [Fact]
    public async Task Relay_process_killed_after_publish_before_marking_redelivers_and_consumer_applies_once()
    {
        var cs = await Infra.CreateDatabaseAsync();
        var suffix = Guid.NewGuid().ToString("N")[..8];
        var topology = TopologyEnv(suffix);

        await using var consumer = new ConsumerProcess();
        await consumer.StartAsync(cs, Infra.RabbitMq, topology);

        Guid orderId;
        Guid messageId;
        // The API runs as a separate process. A test-only delay keeps it between the publisher confirm
        // and marking the row, so the kill lands in that window.
        var crashing = TopologyEnv(suffix);
        crashing["Outbox__TestOnlyDelayAfterPublishMs"] = "20000";
        crashing["Outbox__LeaseSeconds"] = "5";
        await using (var api = await ApiProcess.StartAsync(cs, Infra.RabbitMq, crashing))
        {
            using var client = api.CreateClient();
            orderId = await PlaceAsync(client, "m-crash");

            // The consumer applied the event, so the broker confirmed it to the relay.
            Assert.True(await EventuallyTrueAsync(async () => await PositionAsync(cs, "ACC-9", "XYZ") == 4m, TimeSpan.FromSeconds(30)));
            await using (var db = Infra.OpenDb(cs))
            {
                var row = await db.OutboxMessages.AsNoTracking().SingleAsync(m => m.AggregateId == orderId);
                messageId = row.Id;
                Assert.Equal(OutboxStatus.Pending, row.Status);
                Assert.NotNull(row.LockOwner);
            }

            Assert.False(api.HasExited);
            api.Kill();
            Assert.True(api.HasExited);
        }

        await using (var db = Infra.OpenDb(cs))
        {
            var row = await db.OutboxMessages.AsNoTracking().SingleAsync(m => m.Id == messageId);
            Assert.Equal(OutboxStatus.Pending, row.Status);
            Assert.Null(row.PublishedAt);
        }

        // Start the API again without the delay. After the lease expires the relay publishes the same message again.
        var restarted = TopologyEnv(suffix);
        restarted["Outbox__LeaseSeconds"] = "5";
        await using (var api = await ApiProcess.StartAsync(cs, Infra.RabbitMq, restarted))
        {
            var published = await EventuallyAsync(async () =>
            {
                await using var db = Infra.OpenDb(cs);
                return await db.OutboxMessages.AsNoTracking().FirstOrDefaultAsync(m => m.Id == messageId && m.Status == OutboxStatus.Published);
            }, TimeSpan.FromSeconds(40));
            Assert.NotNull(published.PublishedAt);

            // The consumer must receive the redelivery; otherwise "applied once" proves nothing.
            Assert.True(
                await EventuallyTrueAsync(() => Task.FromResult(consumer.Output.Contains($"Duplicate delivery of message {messageId}", StringComparison.Ordinal)), TimeSpan.FromSeconds(30)),
                "consumer did not log a duplicate delivery:" + Environment.NewLine + consumer.Output);

            await Task.Delay(1000);
            Assert.Equal(4m, await PositionAsync(cs, "ACC-9", "XYZ"));
            await using var cdb = Infra.OpenConsumerDb(cs);
            Assert.Equal(1, await cdb.InboxMessages.CountAsync(m => m.MessageId == messageId));
        }
    }

    [Trait("Category", "Integration")]
    [Fact]
    public async Task Test_only_publish_delay_is_ignored_outside_development_and_logged_as_warning()
    {
        var cs = await Infra.CreateDatabaseAsync();
        var suffix = Guid.NewGuid().ToString("N")[..8];
        var env = TopologyEnv(suffix);
        env["ASPNETCORE_ENVIRONMENT"] = "Production";
        env["Outbox__TestOnlyDelayAfterPublishMs"] = "20000";
        await using var api = await ApiProcess.StartAsync(cs, Infra.RabbitMq, env);
        using var client = api.CreateClient();
        var orderId = await PlaceAsync(client, "m-delay-prod");

        // With the delay honored, the row would stay Pending for 20 seconds.
        var published = await EventuallyAsync(async () =>
        {
            await using var db = Infra.OpenDb(cs);
            return await db.OutboxMessages.AsNoTracking().FirstOrDefaultAsync(m => m.AggregateId == orderId && m.Status == OutboxStatus.Published);
        }, TimeSpan.FromSeconds(10));
        Assert.NotNull(published);
        Assert.True(
            await EventuallyTrueAsync(() => Task.FromResult(api.Output.Contains("Outbox:TestOnlyDelayAfterPublishMs is 20000 but is ignored", StringComparison.Ordinal)), TimeSpan.FromSeconds(5)),
            "no warning about the ignored delay:" + Environment.NewLine + api.Output);
    }

    [Trait("Category", "Integration")]
    [Fact]
    public async Task Broker_container_stopped_order_is_accepted_then_published_after_broker_starts_again()
    {
        var cs = await Infra.CreateDatabaseAsync();
        var suffix = Guid.NewGuid().ToString("N")[..8];

        // A dedicated broker with a fixed host port, so the address stays the same after the restart.
        var port = ApiProcess.FreePort();
        var broker = new RabbitMqBuilder(ContainersFixture.RabbitMqImage)
            .WithUsername("orderflow")
            .WithPassword("broker-test")
            .WithPortBinding(port, 5672)
            .Build();
        await broker.StartAsync();
        try
        {
            var uri = $"amqp://orderflow:broker-test@127.0.0.1:{port}/";
            var env = TopologyEnv(suffix);

            await using var consumer = new ConsumerProcess();
            await consumer.StartAsync(cs, uri, env);
            await using var api = await ApiProcess.StartAsync(cs, uri, env);
            using var client = api.CreateClient();

            await broker.StopAsync();

            var orderId = await PlaceAsync(client, "m-down");
            var failed = await EventuallyAsync(async () =>
            {
                await using var db = Infra.OpenDb(cs);
                return await db.OutboxMessages.AsNoTracking().FirstOrDefaultAsync(m => m.AggregateId == orderId && m.Attempts >= 1);
            }, TimeSpan.FromSeconds(30));
            Assert.Equal(OutboxStatus.Pending, failed.Status);
            Assert.Null(failed.PublishedAt);
            Assert.False(string.IsNullOrEmpty(failed.LastError));
            Assert.Equal(HttpStatusCode.OK, (await client.GetAsync($"/orders/{orderId}")).StatusCode);

            await broker.StartAsync();
            Assert.Equal(port, broker.GetMappedPublicPort(5672));

            await EventuallyAsync(async () =>
            {
                await using var db = Infra.OpenDb(cs);
                return await db.OutboxMessages.AsNoTracking().FirstOrDefaultAsync(m => m.AggregateId == orderId && m.Status == OutboxStatus.Published);
            }, TimeSpan.FromSeconds(90));
            Assert.True(await EventuallyTrueAsync(async () => await PositionAsync(cs, "ACC-9", "XYZ") == 4m, TimeSpan.FromSeconds(60)));
        }
        finally
        {
            await broker.DisposeAsync();
        }
    }

    [Trait("Category", "Integration")]
    [Fact]
    public async Task Dispatcher_gives_up_after_max_attempts_marks_failed_and_health_reports_degraded()
    {
        var cs = await Infra.CreateDatabaseAsync();
        await using (var db = Infra.OpenDb(cs))
        {
            db.OutboxMessages.Add(new OutboxMessage
            {
                Id = Guid.NewGuid(),
                AggregateId = Guid.NewGuid(),
                Type = "order.placed",
                RoutingKey = "order.placed",
                Payload = "{}",
                OccurredAt = DateTimeOffset.UtcNow,
                NextAttemptAt = DateTimeOffset.UtcNow,
                Attempts = 9,
                Status = OutboxStatus.Pending,
            });
            await db.SaveChangesAsync();
        }

        await using var factory = new ApiFactory { ConnectionString = cs, RabbitMqUri = "amqp://127.0.0.1:1/", OutboxEnabled = false };
        using var client = factory.CreateClient();
        Assert.Equal("Healthy", await ReadStatusAsync(client, "/health/outbox"));

        var dispatcher = factory.Services.GetRequiredService<OutboxDispatcher>();
        Assert.Equal(1, await dispatcher.DispatchBatchAsync(CancellationToken.None));

        await using (var check = Infra.OpenDb(cs))
        {
            var row = await check.OutboxMessages.AsNoTracking().SingleAsync();
            Assert.Equal(10, row.Attempts);
            Assert.Equal(OutboxStatus.Failed, row.Status);
            Assert.Null(row.LockOwner);
        }

        var health = await client.GetAsync("/health/outbox");
        Assert.Equal(HttpStatusCode.OK, health.StatusCode);
        Assert.Equal("Degraded", await health.Content.ReadAsStringAsync());
    }

    private static async Task<string> ReadStatusAsync(HttpClient client, string url) =>
        await (await client.GetAsync(url)).Content.ReadAsStringAsync();

    [Trait("Category", "Integration")]
    [Fact]
    public async Task Claim_skips_rows_leased_by_another_relay_and_takes_rows_with_expired_lease()
    {
        var cs = await Infra.CreateDatabaseAsync();
        var leased = Guid.NewGuid();
        var expired = Guid.NewGuid();
        await using (var db = Infra.OpenDb(cs))
        {
            db.OutboxMessages.AddRange(
                new OutboxMessage { Id = leased, AggregateId = Guid.NewGuid(), Type = "t", RoutingKey = "order.placed", Payload = "{}", OccurredAt = DateTimeOffset.UtcNow, NextAttemptAt = DateTimeOffset.UtcNow.AddMinutes(-1), LockedUntil = DateTimeOffset.UtcNow.AddMinutes(5), LockOwner = Guid.NewGuid() },
                new OutboxMessage { Id = expired, AggregateId = Guid.NewGuid(), Type = "t", RoutingKey = "order.placed", Payload = "{}", OccurredAt = DateTimeOffset.UtcNow, NextAttemptAt = DateTimeOffset.UtcNow.AddMinutes(-1), LockedUntil = DateTimeOffset.UtcNow.AddMinutes(-1), LockOwner = Guid.NewGuid() });
            await db.SaveChangesAsync();
        }

        await using var factory = new ApiFactory { ConnectionString = cs, RabbitMqUri = "amqp://127.0.0.1:1/", OutboxEnabled = false };
        _ = factory.CreateClient();
        var dispatcher = factory.Services.GetRequiredService<OutboxDispatcher>();
        Assert.Equal(1, await dispatcher.DispatchBatchAsync(CancellationToken.None));

        await using var check = Infra.OpenDb(cs);
        Assert.Equal(0, (await check.OutboxMessages.AsNoTracking().SingleAsync(m => m.Id == leased)).Attempts);
        Assert.Equal(1, (await check.OutboxMessages.AsNoTracking().SingleAsync(m => m.Id == expired)).Attempts);
    }

    [Trait("Category", "Integration")]
    [Fact]
    public async Task Redelivered_message_does_not_change_the_position_twice()
    {
        var cs = await Infra.CreateDatabaseAsync();
        await using var consumer = new ConsumerFactory { ConnectionString = cs, Suffix = Guid.NewGuid().ToString("N")[..8] };
        _ = consumer.CreateClient();
        using var projectionScope = consumer.Services.CreateScope();
        var projection = projectionScope.ServiceProvider.GetRequiredService<PositionProjection>();

        var id = Guid.NewGuid();
        var orderId = Guid.NewGuid();
        var payload = Event(id, "order.placed", orderId, "ACC-R", "RRR", "Buy", 7);

        Assert.Equal(HandleOutcome.Applied, await projection.HandleAsync(id.ToString(), payload, CancellationToken.None));
        Assert.Equal(HandleOutcome.Duplicate, await projection.HandleAsync(id.ToString(), payload, CancellationToken.None));
        Assert.Equal(HandleOutcome.Duplicate, await projection.HandleAsync(id.ToString(), payload, CancellationToken.None));
        Assert.Equal(7m, await PositionAsync(cs, "ACC-R", "RRR"));

        // Concurrent redeliveries of another message.
        var id2 = Guid.NewGuid();
        var payload2 = Event(id2, "order.placed", Guid.NewGuid(), "ACC-R", "RRR", "Sell", 2);
        var outcomes = await Task.WhenAll(Enumerable.Range(0, 6).Select(_ => Task.Run(() => HandleInScopeAsync(consumer.Services, id2, payload2))));
        Assert.Equal(1, outcomes.Count(o => o == HandleOutcome.Applied));
        Assert.Equal(5, outcomes.Count(o => o == HandleOutcome.Duplicate));
        Assert.Equal(5m, await PositionAsync(cs, "ACC-R", "RRR"));
    }

    private static async Task<HandleOutcome> HandleInScopeAsync(IServiceProvider services, Guid id, byte[] payload)
    {
        await using var scope = services.CreateAsyncScope();
        return await scope.ServiceProvider.GetRequiredService<PositionProjection>().HandleAsync(id.ToString(), payload, CancellationToken.None);
    }

    internal static byte[] Event(Guid messageId, string type, Guid orderId, string account, string instrument, string side, decimal quantity) =>
        Encoding.UTF8.GetBytes($$"""
            {"messageId":"{{messageId}}","type":"{{type}}","occurredAt":"2026-12-24T12:00:00Z","orderId":"{{orderId}}","accountId":"{{account}}","instrument":"{{instrument}}","side":"{{side}}","quantity":{{quantity.ToString(System.Globalization.CultureInfo.InvariantCulture)}},"price":1}
            """);

    [Trait("Category", "Integration")]
    [Fact]
    public async Task Cancel_event_reverses_position_and_cancel_before_placed_is_not_applied()
    {
        var cs = await Infra.CreateDatabaseAsync();
        await using var consumer = new ConsumerFactory { ConnectionString = cs, Suffix = Guid.NewGuid().ToString("N")[..8] };
        _ = consumer.CreateClient();
        using var projectionScope = consumer.Services.CreateScope();
        var projection = projectionScope.ServiceProvider.GetRequiredService<PositionProjection>();

        var o1 = Guid.NewGuid();
        await projection.HandleAsync(PeekLast.ToString(), Event(PeekLast, "order.placed", o1, "ACC-C", "CCC", "Buy", 3), CancellationToken.None);
        Assert.Equal(3m, await PositionAsync(cs, "ACC-C", "CCC"));
        var cancelId = Guid.NewGuid();
        await projection.HandleAsync(cancelId.ToString(), Event(cancelId, "order.cancelled", o1, "ACC-C", "CCC", "Buy", 3), CancellationToken.None);
        Assert.Equal(0m, await PositionAsync(cs, "ACC-C", "CCC"));

        // Cancel arrives before placed.
        var o2 = Guid.NewGuid();
        var c2 = Guid.NewGuid();
        await projection.HandleAsync(c2.ToString(), Event(c2, "order.cancelled", o2, "ACC-C", "DDD", "Sell", 5), CancellationToken.None);
        var p2 = Guid.NewGuid();
        await projection.HandleAsync(p2.ToString(), Event(p2, "order.placed", o2, "ACC-C", "DDD", "Sell", 5), CancellationToken.None);
        Assert.Null(await PositionAsync(cs, "ACC-C", "DDD"));
    }

    private static Guid PeekLast => _lastPlaced;

    private static readonly Guid _lastPlaced = Guid.NewGuid();

    [Trait("Category", "Integration")]
    [Fact]
    public async Task Invalid_messages_are_rejected_by_the_projection()
    {
        var cs = await Infra.CreateDatabaseAsync();
        await using var consumer = new ConsumerFactory { ConnectionString = cs, Suffix = Guid.NewGuid().ToString("N")[..8] };
        _ = consumer.CreateClient();
        using var projectionScope = consumer.Services.CreateScope();
        var projection = projectionScope.ServiceProvider.GetRequiredService<PositionProjection>();
        var id = Guid.NewGuid();
        var payload = Event(id, "order.placed", Guid.NewGuid(), "A", "B", "Buy", 1);

        Assert.Equal(HandleOutcome.Rejected, await projection.HandleAsync(null, payload, CancellationToken.None));
        Assert.Equal(HandleOutcome.Rejected, await projection.HandleAsync("not-a-guid", payload, CancellationToken.None));
        Assert.Equal(HandleOutcome.Rejected, await projection.HandleAsync(Guid.NewGuid().ToString(), payload, CancellationToken.None));
        Assert.Equal(HandleOutcome.Rejected, await projection.HandleAsync(id.ToString(), Encoding.UTF8.GetBytes("{broken"), CancellationToken.None));
        Assert.Equal(HandleOutcome.Rejected, await projection.HandleAsync(id.ToString(), Event(id, "order.unknown", Guid.NewGuid(), "A", "B", "Buy", 1), CancellationToken.None));

        await using var db = Infra.OpenConsumerDb(cs);
        Assert.Equal(0, await db.InboxMessages.CountAsync());
    }

    [Trait("Category", "Integration")]
    [Fact]
    public async Task Poison_message_on_the_queue_is_dead_lettered()
    {
        var cs = await Infra.CreateDatabaseAsync();
        var suffix = Guid.NewGuid().ToString("N")[..8];
        await using var consumer = new ConsumerFactory { ConnectionString = cs, Suffix = suffix };
        _ = consumer.CreateClient();

        await using var connection = await ConnectAsync();
        await using var channel = await connection.CreateChannelAsync();
        var queue = $"orderflow.test.{suffix}.q";
        var dlq = $"orderflow.test.{suffix}.dlq";

        await EventuallyAsync(async () =>
        {
            try
            {
                await using var probe = await connection.CreateChannelAsync();
                await probe.QueueDeclarePassiveAsync(queue);
                return "ok";
            }
            catch (RabbitMQ.Client.Exceptions.OperationInterruptedException)
            {
                return null;
            }
        }, TimeSpan.FromSeconds(20));

        var props = new BasicProperties { MessageId = "not-a-guid", Persistent = true };
        await channel.BasicPublishAsync($"orderflow.test.{suffix}", "order.placed", mandatory: true, basicProperties: props, body: Encoding.UTF8.GetBytes("{}"));

        var dead = await EventuallyAsync(async () => await channel.BasicGetAsync(dlq, autoAck: true), TimeSpan.FromSeconds(30));
        Assert.Equal("not-a-guid", dead.BasicProperties.MessageId);

        await using var db = Infra.OpenConsumerDb(cs);
        Assert.Equal(0, await db.InboxMessages.CountAsync());
    }

    [Trait("Category", "Integration")]
    [Fact]
    public async Task Cancel_flows_through_rabbitmq_and_returns_the_position_to_zero()
    {
        var cs = await Infra.CreateDatabaseAsync();
        await using var api = new ApiFactory { ConnectionString = cs };
        await using var consumer = new ConsumerFactory { ConnectionString = cs, Suffix = api.Suffix };
        _ = consumer.CreateClient();
        using var client = api.CreateAuthorizedClient();

        var orderId = await PlaceAsync(client, "m-c1", """{"accountId":"ACC-F","instrument":"FFF","side":"Sell","quantity":6,"price":1}""");
        Assert.True(await EventuallyTrueAsync(async () => await PositionAsync(cs, "ACC-F", "FFF") == -6m, TimeSpan.FromSeconds(30)));

        var cancel = await client.SendAsync(OrdersApiTests.Post($"/orders/{orderId}/cancel", null, "m-c2"));
        Assert.Equal(HttpStatusCode.OK, cancel.StatusCode);
        Assert.True(await EventuallyTrueAsync(async () => await PositionAsync(cs, "ACC-F", "FFF") == 0m, TimeSpan.FromSeconds(30)));
    }
}
