using System.Text;
using System.Text.Json;
using EventStore.Client;
using Grpc.Core;
using Microsoft.EntityFrameworkCore;
using ServiceB.Data;
using SharedModels;

namespace ServiceB.Workers;

public class ReadModelRebuildCommandWorker : BackgroundService
{
    private const string LegacyCustomerStreamName = "customers";
    private const string CustomerCategoryStreamName = "$ce-customers";

    private readonly IConfiguration _configuration;
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ILogger<ReadModelRebuildCommandWorker> _logger;

    private EventStorePersistentSubscriptionsClient? _persistentSubscriptionsClient;
    private EventStoreClient? _eventStoreClient;

    public ReadModelRebuildCommandWorker(
        IConfiguration configuration,
        IServiceScopeFactory scopeFactory,
        ILogger<ReadModelRebuildCommandWorker> logger)
    {
        _configuration = configuration;
        _scopeFactory = scopeFactory;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var eventStoreSection = _configuration.GetSection("EventStore");
        var connectionString = eventStoreSection["ConnectionString"] ?? "esdb://admin:changeit@localhost:2113?tls=false";
        var retryDelayMs = eventStoreSection.GetValue<int?>("RetryDelayMs") ?? 1000;

        var settings = EventStoreClientSettings.Create(connectionString);
        _persistentSubscriptionsClient = new EventStorePersistentSubscriptionsClient(settings);
        _eventStoreClient = new EventStoreClient(settings);

        var commandSection = _configuration.GetSection("ReadModelRebuildCommands");
        var streamName = commandSection["Stream"] ?? "readmodel-commands";
        var groupName = commandSection["GroupName"] ?? "serviceb-readmodel-commands";
        var autoCreateGroup = commandSection.GetValue<bool?>("AutoCreateGroup") ?? true;
        var maxRetryBeforePark = commandSection.GetValue<int?>("MaxRetryBeforePark") ?? 3;

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                if (autoCreateGroup)
                {
                    await EnsurePersistentSubscriptionGroupExistsAsync(streamName, groupName, stoppingToken);
                }

                var droppedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

                await _persistentSubscriptionsClient.SubscribeToStreamAsync(
                    streamName,
                    groupName,
                    async (subscription, resolvedEvent, retryCount, ct) =>
                    {
                        await HandleCommandAsync(subscription, resolvedEvent, retryCount ?? 0, maxRetryBeforePark, ct);
                    },
                    (subscription, reason, exception) =>
                    {
                        _logger.LogWarning(exception, "Rebuild command subscription dropped. Stream: {Stream}, Group: {Group}, Reason: {Reason}", streamName, groupName, reason);
                        droppedTcs.TrySetResult();
                    },
                    cancellationToken: stoppingToken);

                _logger.LogInformation("Rebuild command subscription connected. Stream: {Stream}, Group: {Group}", streamName, groupName);
                await Task.WhenAny(droppedTcs.Task, Task.Delay(System.Threading.Timeout.Infinite, stoppingToken));
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Rebuild command subscription connection failed. Retrying in {RetryDelayMs} ms", retryDelayMs);
            }

            if (!stoppingToken.IsCancellationRequested)
            {
                await Task.Delay(retryDelayMs, stoppingToken);
            }
        }
    }

    private async Task EnsurePersistentSubscriptionGroupExistsAsync(string streamName, string groupName, CancellationToken cancellationToken)
    {
        try
        {
            var settings = new PersistentSubscriptionSettings(startFrom: StreamPosition.End);
            await _persistentSubscriptionsClient!.CreateAsync(streamName, groupName, settings, cancellationToken: cancellationToken);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.AlreadyExists)
        {
            // Group already exists.
        }
    }

    private async Task HandleCommandAsync(
        PersistentSubscription subscription,
        ResolvedEvent resolvedEvent,
        int currentRetryCount,
        int maxRetryBeforePark,
        CancellationToken cancellationToken)
    {
        var eventId = resolvedEvent.Event.EventId.ToString();

        try
        {
            if (resolvedEvent.Event.EventType != nameof(ReadModelRebuildRequested))
            {
                subscription.Ack(resolvedEvent);
                return;
            }

            var payload = Encoding.UTF8.GetString(resolvedEvent.Event.Data.Span);
            var command = JsonSerializer.Deserialize<ReadModelRebuildRequested>(payload)
                ?? throw new JsonException("ReadModelRebuildRequested payload is invalid.");

            await using var scope = _scopeFactory.CreateAsyncScope();
            var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();

            var alreadyProcessed = await db.ProcessedMessages
                .AnyAsync(x => x.EventId == eventId, cancellationToken);
            if (alreadyProcessed)
            {
                subscription.Ack(resolvedEvent);
                return;
            }

            var projected = await ReadProjectedCustomersAsync(cancellationToken);

            if (command.Full)
            {
                await RebuildFullAsync(db, projected, cancellationToken);
            }
            else
            {
                await RebuildSafeAsync(db, projected, cancellationToken);
            }

            db.ProcessedMessages.Add(new ProcessedMessage
            {
                EventId = eventId,
                ProcessedAtUtc = DateTime.UtcNow
            });
            await db.SaveChangesAsync(cancellationToken);

            subscription.Ack(resolvedEvent);
            _logger.LogInformation("ServiceB rebuild executed from command. RequestId: {RequestId}, Mode: {Mode}, ProjectedCount: {Count}", command.RequestId, command.Full ? "full" : "safe", projected.Count);
        }
        catch (JsonException ex)
        {
            subscription.Nack(PersistentSubscriptionNakEventAction.Park, "Malformed rebuild command payload", resolvedEvent);
            _logger.LogWarning(ex, "Rebuild command parked due to malformed payload. EventNumber: {EventNumber}", resolvedEvent.Event.EventNumber);
        }
        catch (Exception ex)
        {
            if (currentRetryCount + 1 >= maxRetryBeforePark)
            {
                subscription.Nack(PersistentSubscriptionNakEventAction.Park, $"Max retry reached: {ex.Message}", resolvedEvent);
                _logger.LogWarning(ex, "Rebuild command parked after max retries. EventNumber: {EventNumber}, Attempts: {Attempts}", resolvedEvent.Event.EventNumber, currentRetryCount + 1);
                return;
            }

            subscription.Nack(PersistentSubscriptionNakEventAction.Retry, ex.Message, resolvedEvent);
            _logger.LogWarning(ex, "Rebuild command retry requested. EventNumber: {EventNumber}, Attempt: {Attempt}/{MaxRetry}", resolvedEvent.Event.EventNumber, currentRetryCount + 1, maxRetryBeforePark);
        }
    }

    private async Task RebuildSafeAsync(AppDbContext db, Dictionary<Guid, CustomerCreated> projectedByCustomerId, CancellationToken cancellationToken)
    {
        var executionStrategy = db.Database.CreateExecutionStrategy();
        await executionStrategy.ExecuteAsync(async () =>
        {
            await using var tx = await db.Database.BeginTransactionAsync(cancellationToken);

            var projectedIds = projectedByCustomerId.Keys.ToList();
            var existingRows = projectedIds.Count == 0
                ? new List<CustomerCreated>()
                : await db.Customers.Where(x => projectedIds.Contains(x.CustomerId)).ToListAsync(cancellationToken);

            foreach (var existing in existingRows)
            {
                if (!projectedByCustomerId.TryGetValue(existing.CustomerId, out var projected))
                {
                    continue;
                }

                existing.Name = projected.Name;
                existing.Email = projected.Email;
                existing.LastAppliedEventNumber = projected.LastAppliedEventNumber;
                projectedByCustomerId.Remove(existing.CustomerId);
            }

            if (projectedByCustomerId.Count > 0)
            {
                db.Customers.AddRange(projectedByCustomerId.Values);
            }

            await db.SaveChangesAsync(cancellationToken);
            await tx.CommitAsync(cancellationToken);
        });
    }

    private async Task RebuildFullAsync(AppDbContext db, Dictionary<Guid, CustomerCreated> projectedByCustomerId, CancellationToken cancellationToken)
    {
        var rows = projectedByCustomerId.Values.ToList();
        var executionStrategy = db.Database.CreateExecutionStrategy();
        await executionStrategy.ExecuteAsync(async () =>
        {
            await using var tx = await db.Database.BeginTransactionAsync(cancellationToken);

            await db.Customers.ExecuteDeleteAsync(cancellationToken);
            if (rows.Count > 0)
            {
                db.Customers.AddRange(rows);
            }

            await db.SaveChangesAsync(cancellationToken);
            await tx.CommitAsync(cancellationToken);
        });
    }

    private async Task<Dictionary<Guid, CustomerCreated>> ReadProjectedCustomersAsync(CancellationToken cancellationToken)
    {
        var events = await ReadAllCustomerEventsAsync(cancellationToken);
        var customersById = new Dictionary<Guid, CustomerCreated>();

        foreach (var resolvedEvent in events)
        {
            var eventNumber = checked((long)resolvedEvent.Event.EventNumber.ToUInt64());

            if (resolvedEvent.Event.EventType == nameof(CustomerCreated))
            {
                var created = JsonSerializer.Deserialize<CustomerCreated>(resolvedEvent.Event.Data.Span);
                if (created is null || created.CustomerId == Guid.Empty)
                {
                    continue;
                }

                customersById[created.CustomerId] = new CustomerCreated
                {
                    CustomerId = created.CustomerId,
                    Name = created.Name,
                    Email = created.Email,
                    LastAppliedEventNumber = eventNumber
                };
            }
            else if (resolvedEvent.Event.EventType == nameof(CustomerUpdated))
            {
                var updated = JsonSerializer.Deserialize<CustomerUpdated>(resolvedEvent.Event.Data.Span);
                if (updated is null || updated.CustomerId == Guid.Empty)
                {
                    continue;
                }

                if (customersById.TryGetValue(updated.CustomerId, out var existing))
                {
                    if (eventNumber <= existing.LastAppliedEventNumber)
                    {
                        continue;
                    }

                    existing.Name = updated.Name;
                    existing.Email = updated.Email;
                    existing.LastAppliedEventNumber = eventNumber;
                }
            }
            else if (resolvedEvent.Event.EventType == nameof(CustomerDeleted))
            {
                var deleted = JsonSerializer.Deserialize<CustomerDeleted>(resolvedEvent.Event.Data.Span);
                if (deleted is null || deleted.CustomerId == Guid.Empty)
                {
                    continue;
                }

                customersById.Remove(deleted.CustomerId);
            }
        }

        return customersById;
    }

    private async Task<List<ResolvedEvent>> ReadAllCustomerEventsAsync(CancellationToken cancellationToken)
    {
        var events = new List<ResolvedEvent>();
        var (streamName, resolveLinkTos) = await ResolveQueryStreamSettingsAsync(cancellationToken);

        try
        {
            var readResult = _eventStoreClient!.ReadStreamAsync(
                Direction.Forwards,
                streamName,
                StreamPosition.Start,
                resolveLinkTos: resolveLinkTos,
                cancellationToken: cancellationToken);

            await foreach (var resolvedEvent in readResult.WithCancellation(cancellationToken))
            {
                events.Add(resolvedEvent);
            }
        }
        catch (StreamNotFoundException)
        {
            return events;
        }

        return events;
    }

    private async Task<(string StreamName, bool ResolveLinkTos)> ResolveQueryStreamSettingsAsync(CancellationToken cancellationToken)
    {
        try
        {
            var probe = _eventStoreClient!.ReadStreamAsync(
                Direction.Forwards,
                CustomerCategoryStreamName,
                StreamPosition.Start,
                maxCount: 1,
                cancellationToken: cancellationToken);

            await foreach (var _ in probe.WithCancellation(cancellationToken))
            {
                break;
            }

            return (CustomerCategoryStreamName, true);
        }
        catch (StreamNotFoundException)
        {
            return (LegacyCustomerStreamName, false);
        }
    }
}
