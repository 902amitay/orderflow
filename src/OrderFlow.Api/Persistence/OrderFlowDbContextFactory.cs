using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Design;

namespace OrderFlow.Api.Persistence;

/// <summary>Used only by <c>dotnet ef</c> at design time. Reads the connection string from the environment.</summary>
public sealed class OrderFlowDbContextFactory : IDesignTimeDbContextFactory<OrderFlowDbContext>
{
    public OrderFlowDbContext CreateDbContext(string[] args)
    {
        var connectionString = Environment.GetEnvironmentVariable("ConnectionStrings__OrderFlow")
            ?? "Host=localhost;Database=orderflow;Username=orderflow";
        var options = new DbContextOptionsBuilder<OrderFlowDbContext>().UseNpgsql(connectionString).Options;
        return new OrderFlowDbContext(options);
    }
}
