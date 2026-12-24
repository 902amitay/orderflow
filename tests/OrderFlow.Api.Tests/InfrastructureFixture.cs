extern alias consumer;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using OrderFlow.Api.Persistence;
using consumer::OrderFlow.Consumer;
using Testcontainers.PostgreSql;
using Testcontainers.RabbitMq;

namespace OrderFlow.Api.Tests;

/// <summary>
/// Integration tests start PostgreSQL and RabbitMQ with Testcontainers, so they need a working Docker daemon
/// and nothing else. The containers are shared by all integration tests and removed when the test run ends.
/// Each test gets its own database, created from the EF Core migrations of both services.
/// </summary>
public sealed class ContainersFixture : IAsyncLifetime
{
    public const string PostgresImage = "postgres:17.12-alpine3.24";
    public const string RabbitMqImage = "rabbitmq:4-alpine";

    private readonly PostgreSqlContainer _postgres = new PostgreSqlBuilder(PostgresImage)
        .WithDatabase("postgres")
        .WithUsername("orderflow")
        .WithPassword(Guid.NewGuid().ToString("N"))
        .Build();

    private readonly RabbitMqContainer _rabbit = new RabbitMqBuilder(RabbitMqImage)
        .WithUsername("orderflow")
        .WithPassword(Guid.NewGuid().ToString("N"))
        .Build();

    public string PostgresAdminConnectionString => _postgres.GetConnectionString();

    public string RabbitMqConnectionString => _rabbit.GetConnectionString();

    public async Task InitializeAsync()
    {
        await Task.WhenAll(_postgres.StartAsync(), _rabbit.StartAsync());
        Infra.Containers = this;
    }

    public async Task DisposeAsync()
    {
        await _rabbit.DisposeAsync();
        await _postgres.DisposeAsync();
    }
}

[CollectionDefinition(Name)]
public sealed class ContainersGroup : ICollectionFixture<ContainersFixture>
{
    public const string Name = "containers";
}

public static class Infra
{
    internal static ContainersFixture? Containers { get; set; }

    private static ContainersFixture Current =>
        Containers ?? throw new InvalidOperationException("The containers fixture has not started.");

    public static string Postgres => Current.PostgresAdminConnectionString;

    public static string RabbitMq => Current.RabbitMqConnectionString;

    public static async Task<string> CreateDatabaseAsync()
    {
        var name = "orderflow_test_" + Guid.NewGuid().ToString("N");
        await using (var admin = new NpgsqlConnection(Postgres))
        {
            await admin.OpenAsync();
            await using var cmd = new NpgsqlCommand($"CREATE DATABASE \"{name}\"", admin);
            await cmd.ExecuteNonQueryAsync();
        }

        var cs = new NpgsqlConnectionStringBuilder(Postgres) { Database = name }.ConnectionString;
        await MigrateAsync(cs);
        return cs;
    }

    public static async Task MigrateAsync(string cs)
    {
        await using (var db = OpenDb(cs))
        {
            await db.Database.MigrateAsync();
        }

        await using (var db = OpenConsumerDb(cs))
        {
            await db.Database.MigrateAsync();
        }
    }

    public static OrderFlowDbContext OpenDb(string connectionString) =>
        new(new DbContextOptionsBuilder<OrderFlowDbContext>().UseNpgsql(connectionString).Options);

    public static ConsumerDbContext OpenConsumerDb(string connectionString) =>
        new(new DbContextOptionsBuilder<ConsumerDbContext>()
            .UseNpgsql(connectionString, n => n.MigrationsHistoryTable("__EFMigrationsHistory_Consumer")).Options);
}
