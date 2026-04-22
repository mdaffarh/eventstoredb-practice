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

// Best-practice projection path: build read model from EventStore persistent subscription.
if (builder.Configuration.GetValue<bool?>("EventStoreReadModel:Enabled") ?? true)
{
    builder.Services.AddHostedService<EventStoreReadModelProjectionWorker>();
}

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

// Ensure database schema exists before API and projection worker start processing.
using (var scope = app.Services.CreateScope())
{
    var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();
    // Apply EF Core migrations instead of using raw SQL schema patches.
    db.Database.Migrate();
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