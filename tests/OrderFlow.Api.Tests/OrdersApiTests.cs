using Microsoft.Extensions.DependencyInjection;
using System.Net;
using System.Text;
using System.Text.Json;
using Microsoft.EntityFrameworkCore;
using OrderFlow.Api.Domain;
using OrderFlow.Api.Orders;

namespace OrderFlow.Api.Tests;

[Collection(ContainersGroup.Name)]
public class OrdersApiTests : IAsyncLifetime, IDisposable
{
    private string _cs = string.Empty;
    private ApiFactory _factory = null!;
    private HttpClient _client = null!;

    private const string Body = """
        {"accountId":"ACC-1","instrument":"ABC","side":"Buy","quantity":10,"price":12.5}
        """;

    public async Task InitializeAsync()
    {
        _cs = await Infra.CreateDatabaseAsync();
        // Relay off: these tests check what the request commits, before anything is published.
        _factory = new ApiFactory { ConnectionString = _cs, OutboxEnabled = false };
        _client = _factory.CreateAuthorizedClient();
    }

    public async Task DisposeAsync()
    {
        _client?.Dispose();
        if (_factory is not null)
        {
            await _factory.DisposeAsync();
        }
    }

    public void Dispose()
    {
        _client?.Dispose();
        _factory?.Dispose();
        GC.SuppressFinalize(this);
    }

    internal static HttpRequestMessage Post(string url, string? body, string? key)
    {
        var req = new HttpRequestMessage(HttpMethod.Post, url);
        if (body is not null)
        {
            req.Content = new StringContent(body, Encoding.UTF8, "application/json");
        }

        if (key is not null)
        {
            req.Headers.TryAddWithoutValidation("Idempotency-Key", key);
        }

        return req;
    }

    private static async Task<JsonElement> ReadJsonAsync(HttpResponseMessage r) =>
        JsonDocument.Parse(await r.Content.ReadAsStringAsync()).RootElement.Clone();

    [Trait("Category", "Integration")]
    [Fact]
    public async Task Place_order_commits_order_outbox_row_and_key_record_together()
    {
        var response = await _client.SendAsync(Post("/orders", Body, "k-1"));

        Assert.Equal(HttpStatusCode.Created, response.StatusCode);
        var order = await ReadJsonAsync(response);
        var id = order.GetProperty("id").GetGuid();
        Assert.Equal($"/orders/{id}", response.Headers.Location?.OriginalString);
        Assert.Equal("Accepted", order.GetProperty("status").GetString());
        Assert.Equal("ABC", order.GetProperty("instrument").GetString());

        await using var db = Infra.OpenDb(_cs);
        Assert.Equal(1, await db.Orders.CountAsync());
        var outbox = Assert.Single(await db.OutboxMessages.ToListAsync());
        Assert.Equal(id, outbox.AggregateId);
        Assert.Equal(OrderEventTypes.Placed, outbox.Type);
        Assert.Equal(OutboxStatus.Pending, outbox.Status);
        var key = Assert.Single(await db.IdempotencyRecords.ToListAsync());
        Assert.Equal("k-1", key.Key);
        Assert.Equal(201, key.ResponseStatus);
        Assert.Equal($"/orders/{id}", key.ResponseLocation);
    }

    [Trait("Category", "Integration")]
    [Fact]
    public async Task Get_order_returns_it_and_unknown_id_is_404_problem_details()
    {
        var created = await ReadJsonAsync(await _client.SendAsync(Post("/orders", Body, "k-get")));
        var id = created.GetProperty("id").GetGuid();

        var found = await _client.GetAsync($"/orders/{id}");
        Assert.Equal(HttpStatusCode.OK, found.StatusCode);
        Assert.Equal(id, (await ReadJsonAsync(found)).GetProperty("id").GetGuid());

        var missing = await _client.GetAsync($"/orders/{Guid.NewGuid()}");
        Assert.Equal(HttpStatusCode.NotFound, missing.StatusCode);
        Assert.Equal("application/problem+json", missing.Content.Headers.ContentType?.MediaType);
    }

    [Trait("Category", "Integration")]
    [Fact]
    public async Task Missing_idempotency_key_is_400_on_place_and_cancel()
    {
        var place = await _client.SendAsync(Post("/orders", Body, null));
        Assert.Equal(HttpStatusCode.BadRequest, place.StatusCode);
        Assert.Equal("application/problem+json", place.Content.Headers.ContentType?.MediaType);

        var cancel = await _client.SendAsync(Post($"/orders/{Guid.NewGuid()}/cancel", null, null));
        Assert.Equal(HttpStatusCode.BadRequest, cancel.StatusCode);

        await using var db = Infra.OpenDb(_cs);
        Assert.Equal(0, await db.Orders.CountAsync());
        Assert.Equal(0, await db.IdempotencyRecords.CountAsync());
    }

    [Trait("Category", "Integration")]
    [Theory]
    [InlineData("bad key")]
    [InlineData("")]
    public async Task Invalid_idempotency_key_is_400(string key)
    {
        var response = await _client.SendAsync(Post("/orders", Body, key));
        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
    }

    [Trait("Category", "Integration")]
    [Theory]
    [InlineData("""{"accountId":"ACC-1","instrument":"ABC","side":"Buy","quantity":0,"price":1}""")]
    [InlineData("""{"accountId":"ACC-1","instrument":"ABC","side":"Hold","quantity":1,"price":1}""")]
    [InlineData("""{"accountId":"ACC-1","instrument":"ABC","side":"Buy","quantity":1,"price":1,"unexpected":true}""")]
    [InlineData("""not json""")]
    [InlineData("")]
    public async Task Invalid_body_is_400_and_nothing_is_written(string body)
    {
        var response = await _client.SendAsync(Post("/orders", body, "k-invalid"));

        Assert.Equal(HttpStatusCode.BadRequest, response.StatusCode);
        await using var db = Infra.OpenDb(_cs);
        Assert.Equal(0, await db.Orders.CountAsync());
        Assert.Equal(0, await db.OutboxMessages.CountAsync());
        Assert.Equal(0, await db.IdempotencyRecords.CountAsync());
    }

    [Trait("Category", "Integration")]
    [Fact]
    public async Task Retry_with_same_key_and_same_payload_returns_the_stored_response()
    {
        var first = await _client.SendAsync(Post("/orders", Body, "k-retry"));
        // Different JSON formatting and identifier case, same normalized request.
        var second = await _client.SendAsync(Post("/orders", """{ "price": 12.50, "quantity": 10.0, "side": "BUY", "instrument": "abc", "accountId": "ACC-1" }""", "k-retry"));

        Assert.Equal(HttpStatusCode.Created, first.StatusCode);
        Assert.Equal(HttpStatusCode.Created, second.StatusCode);
        Assert.False(first.Headers.Contains(OrderEndpoints.ReplayedHeader));
        Assert.Equal("true", Assert.Single(second.Headers.GetValues(OrderEndpoints.ReplayedHeader)));
        Assert.Equal(await first.Content.ReadAsStringAsync(), await second.Content.ReadAsStringAsync());
        Assert.Equal(first.Headers.Location, second.Headers.Location);

        await using var db = Infra.OpenDb(_cs);
        Assert.Equal(1, await db.Orders.CountAsync());
        Assert.Equal(1, await db.OutboxMessages.CountAsync());
    }

    [Trait("Category", "Integration")]
    [Fact]
    public async Task Same_key_with_different_payload_is_422()
    {
        Assert.Equal(HttpStatusCode.Created, (await _client.SendAsync(Post("/orders", Body, "k-diff"))).StatusCode);
        var second = await _client.SendAsync(Post("/orders", Body.Replace("\"quantity\":10", "\"quantity\":11", StringComparison.Ordinal), "k-diff"));

        Assert.Equal(HttpStatusCode.UnprocessableEntity, second.StatusCode);
        Assert.Equal("application/problem+json", second.Content.Headers.ContentType?.MediaType);
        await using var db = Infra.OpenDb(_cs);
        Assert.Equal(1, await db.Orders.CountAsync());
    }

    [Trait("Category", "Integration")]
    [Fact]
    public async Task Parallel_posts_with_the_same_key_create_exactly_one_order_and_one_outbox_row()
    {
        const int n = 12;
        var responses = await Task.WhenAll(Enumerable.Range(0, n).Select(_ => _client.SendAsync(Post("/orders", Body, "k-parallel"))));

        var created = responses.Count(r => r.StatusCode == HttpStatusCode.Created);
        var inFlight = responses.Count(r => r.StatusCode == HttpStatusCode.Conflict);
        Assert.Equal(n, created + inFlight);
        Assert.True(created >= 1);

        var ids = new HashSet<Guid>();
        foreach (var r in responses.Where(r => r.StatusCode == HttpStatusCode.Created))
        {
            ids.Add((await ReadJsonAsync(r)).GetProperty("id").GetGuid());
        }

        Assert.Single(ids);

        // Retrying after the dust settles returns the stored response.
        var retry = await _client.SendAsync(Post("/orders", Body, "k-parallel"));
        Assert.Equal(HttpStatusCode.Created, retry.StatusCode);
        Assert.Equal("true", Assert.Single(retry.Headers.GetValues(OrderEndpoints.ReplayedHeader)));

        await using var db = Infra.OpenDb(_cs);
        Assert.Equal(1, await db.Orders.CountAsync());
        Assert.Equal(1, await db.OutboxMessages.CountAsync());
        Assert.Equal(1, await db.IdempotencyRecords.CountAsync());
    }

    [Trait("Category", "Integration")]
    [Fact]
    public async Task Retry_while_the_first_request_is_in_flight_is_409()
    {
        // Hold the same advisory lock the service takes, on a separate connection, to simulate a request in flight.
        OrderValidator.Validate(new PlaceOrderRequest("ACC-1", "ABC", "Buy", 10m, 12.5m), out _);
        var lockKey = OrderService.AdvisoryLockKey(OrderValidator.PlaceScope, "k-inflight");
        await using var conn = new Npgsql.NpgsqlConnection(_cs);
        await conn.OpenAsync();
        await using var tx = await conn.BeginTransactionAsync();
        await using (var cmd = new Npgsql.NpgsqlCommand($"SELECT pg_advisory_xact_lock({lockKey})", conn, tx))
        {
            await cmd.ExecuteNonQueryAsync();
        }

        var response = await _client.SendAsync(Post("/orders", Body, "k-inflight"));
        Assert.Equal(HttpStatusCode.Conflict, response.StatusCode);
        Assert.Equal("application/problem+json", response.Content.Headers.ContentType?.MediaType);

        await tx.RollbackAsync();

        var after = await _client.SendAsync(Post("/orders", Body, "k-inflight"));
        Assert.Equal(HttpStatusCode.Created, after.StatusCode);
        Assert.False(after.Headers.Contains(OrderEndpoints.ReplayedHeader));
    }

    [Trait("Category", "Integration")]
    [Fact]
    public async Task Expired_key_can_be_used_again_and_cleanup_removes_it()
    {
        await using var shortFactory = new ApiFactory { ConnectionString = _cs, OutboxEnabled = false, RetentionHours = 1 };
        using var client = shortFactory.CreateAuthorizedClient();
        Assert.Equal(HttpStatusCode.Created, (await client.SendAsync(Post("/orders", Body, "k-expire"))).StatusCode);

        await using (var db = Infra.OpenDb(_cs))
        {
            await db.IdempotencyRecords.ExecuteUpdateAsync(s => s.SetProperty(r => r.ExpiresAt, DateTimeOffset.UtcNow.AddMinutes(-1)));
        }

        // Expired: treated as a new request, even with a different payload.
        var again = await client.SendAsync(Post("/orders", Body.Replace("ACC-1", "ACC-2", StringComparison.Ordinal), "k-expire"));
        Assert.Equal(HttpStatusCode.Created, again.StatusCode);
        Assert.False(again.Headers.Contains(OrderEndpoints.ReplayedHeader));

        await using (var db = Infra.OpenDb(_cs))
        {
            Assert.Equal(2, await db.Orders.CountAsync());
            var record = Assert.Single(await db.IdempotencyRecords.ToListAsync());
            Assert.True(record.ExpiresAt > DateTimeOffset.UtcNow);
            await db.IdempotencyRecords.ExecuteUpdateAsync(s => s.SetProperty(r => r.ExpiresAt, DateTimeOffset.UtcNow.AddMinutes(-1)));
        }

        var cleanup = shortFactory.Services.GetRequiredService<IdempotencyCleanupService>();
        Assert.Equal(1, await cleanup.DeleteExpiredAsync(CancellationToken.None));
    }

    [Trait("Category", "Integration")]
    [Fact]
    public async Task Cancel_marks_order_cancelled_and_writes_outbox_event_once()
    {
        var created = await ReadJsonAsync(await _client.SendAsync(Post("/orders", Body, "k-place")));
        var id = created.GetProperty("id").GetGuid();

        var cancel = await _client.SendAsync(Post($"/orders/{id}/cancel", null, "k-cancel"));
        Assert.Equal(HttpStatusCode.OK, cancel.StatusCode);
        var cancelled = await ReadJsonAsync(cancel);
        Assert.Equal("Cancelled", cancelled.GetProperty("status").GetString());

        var replay = await _client.SendAsync(Post($"/orders/{id}/cancel", null, "k-cancel"));
        Assert.Equal(HttpStatusCode.OK, replay.StatusCode);
        Assert.Equal("true", Assert.Single(replay.Headers.GetValues(OrderEndpoints.ReplayedHeader)));
        Assert.Equal(await cancel.Content.ReadAsStringAsync(), await replay.Content.ReadAsStringAsync());

        // A different key for an already cancelled order is a conflict, and stores nothing.
        var again = await _client.SendAsync(Post($"/orders/{id}/cancel", null, "k-cancel-2"));
        Assert.Equal(HttpStatusCode.Conflict, again.StatusCode);

        var got = await ReadJsonAsync(await _client.GetAsync($"/orders/{id}"));
        Assert.Equal("Cancelled", got.GetProperty("status").GetString());

        await using var db = Infra.OpenDb(_cs);
        Assert.Equal(1, await db.OutboxMessages.CountAsync(m => m.Type == OrderEventTypes.Cancelled && m.AggregateId == id));
        Assert.Equal(2, await db.OutboxMessages.CountAsync());
    }

    [Trait("Category", "Integration")]
    [Fact]
    public async Task Cancel_unknown_order_is_404_and_does_not_consume_the_key()
    {
        var id = Guid.NewGuid();
        Assert.Equal(HttpStatusCode.NotFound, (await _client.SendAsync(Post($"/orders/{id}/cancel", null, "k-404"))).StatusCode);
        await using var db = Infra.OpenDb(_cs);
        Assert.Equal(0, await db.IdempotencyRecords.CountAsync());
    }

    [Trait("Category", "Integration")]
    [Fact]
    public async Task Configured_api_key_is_enforced_and_health_stays_open()
    {
        await using var factory = new ApiFactory { ConnectionString = _cs, OutboxEnabled = false, ApiKey = "test-api-key-0123456789" }; // gitleaks:allow -- dummy key used only inside this test
        using var anonymous = factory.CreateClient();
        Assert.Equal(HttpStatusCode.Unauthorized, (await anonymous.SendAsync(Post("/orders", Body, "k-auth"))).StatusCode);
        anonymous.DefaultRequestHeaders.Add("X-Api-Key", "test-api-key-0123456789"); // gitleaks:allow -- dummy key used only inside this test
        Assert.Equal(HttpStatusCode.Created, (await anonymous.SendAsync(Post("/orders", Body, "k-auth"))).StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await anonymous.GetAsync("/health/live")).StatusCode);
        Assert.Equal(HttpStatusCode.OK, (await anonymous.GetAsync("/health/ready")).StatusCode);
    }

    [Trait("Category", "Integration")]
    [Fact]
    public async Task OpenApi_document_lists_the_order_endpoints()
    {
        var response = await _client.GetAsync("/openapi/v1.json");
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        var doc = await response.Content.ReadAsStringAsync();
        Assert.Contains("/orders", doc, StringComparison.Ordinal);
        Assert.Contains("/orders/{id}/cancel", doc, StringComparison.Ordinal);
    }
}
