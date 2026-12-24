extern alias consumer;
using Microsoft.EntityFrameworkCore;
using Npgsql;
using OrderFlow.Api.Persistence;
using consumer::OrderFlow.Consumer;

namespace OrderFlow.Api.Tests;

/// <summary>
/// Integration tests need PostgreSQL and RabbitMQ. Set ORDERFLOW_TEST_POSTGRES (admin connection string)
/// and ORDERFLOW_TEST_RABBITMQ (amqp URI). Without them the integration tests fail; they never pass silently.
/// Integration tests carry [Trait("Category", "Integration")]; run unit tests only with
/// <c>dotnet test --filter "Category!=Integration"</c>.
/// Each test gets its own database, created from the EF Core migrations of both services.
/// </summary>
public static class Infra
{
    public static string? Postgres => NullIfEmpty(Environment.GetEnvironmentVariable("ORDERFLOW_TEST_POSTGRES"));
    public static string? RabbitMq => NullIfEmpty(Environment.GetEnvironmentVariable("ORDERFLOW_TEST_RABBITMQ"));

    private static string? NullIfEmpty(string? s) => string.IsNullOrWhiteSpace(s) ? null : s;

    public static void RequireAvailable()
    {
        if (Postgres is null || RabbitMq is null)
        {
            Assert.Fail("ORDERFLOW_TEST_POSTGRES and ORDERFLOW_TEST_RABBITMQ are not set. Integration tests need PostgreSQL and RabbitMQ; run unit tests only with --filter \"Category!=Integration\".");
        }
    }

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
        await using (var db = OpenDb(cs))
        {
            await db.Database.MigrateAsync();
        }

        await using (var db = OpenConsumerDb(cs))
        {
            await db.Database.MigrateAsync();
        }

        return cs;
    }

    public static OrderFlowDbContext OpenDb(string connectionString) =>
        new(new DbContextOptionsBuilder<OrderFlowDbContext>().UseNpgsql(connectionString).Options);

    public static ConsumerDbContext OpenConsumerDb(string connectionString) =>
        new(new DbContextOptionsBuilder<ConsumerDbContext>()
            .UseNpgsql(connectionString, n => n.MigrationsHistoryTable("__EFMigrationsHistory_Consumer")).Options);
}
