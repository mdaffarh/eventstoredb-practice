using Microsoft.OpenApi;
using Microsoft.EntityFrameworkCore;
using ServiceA.Data;
using ServiceA.EventSourcing;
using ServiceA.Workers;

var builder = WebApplication.CreateBuilder(args);

// add services to container
builder.Services.AddControllers();
builder.Services.AddEndpointsApiExplorer();
builder.Services.AddDbContext<AppDbContext>(options =>
    options.UseSqlServer(
        builder.Configuration.GetConnectionString("DefaultConnection"),
        sqlOptions =>
        {
            // Retry transient SQL failures (network hiccup, temporary unavailable, etc.)
            sqlOptions.EnableRetryOnFailure(
                maxRetryCount: 5,
                maxRetryDelay: TimeSpan.FromSeconds(10),
                errorNumbersToAdd: null);
        }));

// EventStoreDB access is handled inside `CustomerEventStore`.
builder.Services.AddScoped<CustomerEventStore>();

builder.Services.AddHostedService<CustomerConsumerA>();
builder.Services.AddHostedService<OutboxPublisherA>();

// add AddSwaggerGen from Swashbuckle
builder.Services.AddSwaggerGen(options =>
{
    options.SwaggerDoc("v1", new OpenApiInfo
    {
        Title = "Service A API",
        Version = "v1"
    });
});

var app = builder.Build();

// Ensure database/table exists so API can write to outbox on first request.
using (var scope = app.Services.CreateScope())
{
    var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
    db.Database.EnsureCreated();

    // Ensure `OutboxMessages` exists for existing databases created before outbox was introduced.
    db.Database.ExecuteSqlRaw(@"
IF OBJECT_ID(N'[OutboxMessages]', N'U') IS NULL
BEGIN
    CREATE TABLE [OutboxMessages] (
        [Id] BIGINT IDENTITY(1,1) NOT NULL,
        [EventType] NVARCHAR(MAX) NOT NULL,
        [Payload] NVARCHAR(MAX) NOT NULL,
        [CreatedAt] DATETIME2 NOT NULL,
        [ProcessedAt] DATETIME2 NULL,
        [LastError] NVARCHAR(MAX) NULL,
        CONSTRAINT [PK_OutboxMessages] PRIMARY KEY ([Id])
    );
END");

    // Ensure stable identifier column exists for create/update projections.
    db.Database.ExecuteSqlRaw(@"
IF COL_LENGTH('Customers', 'CustomerId') IS NULL
BEGIN
    ALTER TABLE [Customers]
    ADD [CustomerId] UNIQUEIDENTIFIER NOT NULL CONSTRAINT [DF_Customers_CustomerId] DEFAULT NEWID();
END");
}

// configure middleware
if (app.Environment.IsDevelopment())
{
    // activate swagger and its ui
    app.UseSwagger();
    app.UseSwaggerUI(options =>
    {
        options.SwaggerEndpoint("/swagger/v1/swagger.json", "v1");
        options.RoutePrefix = "swagger"; 
    });
}

app.UseHttpsRedirection();
app.UseAuthorization();

// map to controller
app.MapControllers();

app.Run();