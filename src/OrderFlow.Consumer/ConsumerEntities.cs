using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Design;

namespace OrderFlow.Consumer;

/// <summary>Inbox row: one per processed message id. Written in the same transaction as the position update.</summary>
public sealed class InboxMessage
{
    public Guid MessageId { get; set; }
    public string Consumer { get; set; } = string.Empty;
    public DateTimeOffset ProcessedAt { get; set; }
}

/// <summary>Consumer-side view of an order, used to apply placed and cancelled events exactly once and in any order.</summary>
public sealed class ConsumedOrder
{
    public Guid OrderId { get; set; }
    public string AccountId { get; set; } = string.Empty;
    public string Instrument { get; set; } = string.Empty;
    public string Side { get; set; } = string.Empty;
    public decimal Quantity { get; set; }
    public bool PlacedApplied { get; set; }
    public bool Cancelled { get; set; }
    public DateTimeOffset UpdatedAt { get; set; }
}

/// <summary>Net position per account and instrument. Buy adds quantity, sell subtracts it.</summary>
public sealed class Position
{
    public string AccountId { get; set; } = string.Empty;
    public string Instrument { get; set; } = string.Empty;
    public decimal NetQuantity { get; set; }
    public DateTimeOffset UpdatedAt { get; set; }
}

public sealed class ConsumerDbContext(DbContextOptions<ConsumerDbContext> options) : DbContext(options)
{
    public DbSet<InboxMessage> InboxMessages => Set<InboxMessage>();
    public DbSet<ConsumedOrder> ConsumedOrders => Set<ConsumedOrder>();
    public DbSet<Position> Positions => Set<Position>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<InboxMessage>(e =>
        {
            e.ToTable("inbox_messages");
            e.HasKey(m => m.MessageId);
            e.Property(m => m.Consumer).HasMaxLength(100).IsRequired();
        });

        modelBuilder.Entity<ConsumedOrder>(e =>
        {
            e.ToTable("consumed_orders");
            e.HasKey(o => o.OrderId);
            e.Property(o => o.AccountId).HasMaxLength(64).IsRequired();
            e.Property(o => o.Instrument).HasMaxLength(64).IsRequired();
            e.Property(o => o.Side).HasMaxLength(8).IsRequired();
            e.Property(o => o.Quantity).HasPrecision(18, 4);
        });

        modelBuilder.Entity<Position>(e =>
        {
            e.ToTable("positions");
            e.HasKey(p => new { p.AccountId, p.Instrument });
            e.Property(p => p.AccountId).HasMaxLength(64);
            e.Property(p => p.Instrument).HasMaxLength(64);
            e.Property(p => p.NetQuantity).HasPrecision(18, 4);
        });
    }
}

/// <summary>Used only by <c>dotnet ef</c>. The consumer keeps its migration history in its own table.</summary>
public sealed class ConsumerDbContextFactory : IDesignTimeDbContextFactory<ConsumerDbContext>
{
    public ConsumerDbContext CreateDbContext(string[] args)
    {
        var cs = Environment.GetEnvironmentVariable("ConnectionStrings__OrderFlow") ?? "Host=localhost;Database=orderflow;Username=orderflow";
        var options = new DbContextOptionsBuilder<ConsumerDbContext>()
            .UseNpgsql(cs, n => n.MigrationsHistoryTable("__EFMigrationsHistory_Consumer"))
            .Options;
        return new ConsumerDbContext(options);
    }
}
