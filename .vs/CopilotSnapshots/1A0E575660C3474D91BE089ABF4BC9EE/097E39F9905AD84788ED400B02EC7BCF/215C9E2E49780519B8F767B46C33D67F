using Microsoft.EntityFrameworkCore;
using SharedModels;

namespace ServiceA.Data;

public class AppDbContext : DbContext
{
    public AppDbContext(DbContextOptions<AppDbContext> options) : base(options)
    {
    }

    // using shared models
    public DbSet<CustomerCreated> Customers => Set<CustomerCreated>();
    public DbSet<OutboxMessage> OutboxMessages => Set<OutboxMessage>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        base.OnModelCreating(modelBuilder);

        modelBuilder.Entity<CustomerCreated>(entity =>
        {
            // Unique stable id for cross-service update matching.
            entity.HasIndex(x => x.CustomerId).IsUnique();
        });

        modelBuilder.Entity<OutboxMessage>(entity =>
        {
            entity.ToTable("OutboxMessages");
            entity.HasKey(x => x.Id);
            entity.Property(x => x.EventType).IsRequired();
            entity.Property(x => x.Payload).IsRequired();
            entity.Property(x => x.CreatedAt).IsRequired();
        });
    }
}