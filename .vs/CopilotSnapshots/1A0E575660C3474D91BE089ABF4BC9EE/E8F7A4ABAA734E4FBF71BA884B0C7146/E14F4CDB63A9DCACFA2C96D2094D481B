using Microsoft.EntityFrameworkCore;
using SharedModels;

namespace ServiceB.Data;

public class AppDbContext : DbContext
{
    public AppDbContext(DbContextOptions<AppDbContext> options) : base(options)
    {
    }

    // using shared models
    public DbSet<CustomerCreated> Customers => Set<CustomerCreated>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        base.OnModelCreating(modelBuilder);

        modelBuilder.Entity<CustomerCreated>(entity =>
        {
            // Unique stable id for cross-service update matching.
            entity.HasIndex(x => x.CustomerId).IsUnique();
        });
    }
}