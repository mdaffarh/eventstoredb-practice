using System.Net.Mail;
using System.Text;
using System.Text.Json;
using EventStore.Client;
using Grpc.Core;
using SharedModels;
using ServiceB.Data;
using Microsoft.EntityFrameworkCore;

namespace ServiceB.Workers;

public class EventStoreReadModelProjectionWorker : BackgroundService
{
    private readonly IConfiguration _configuration;
    private readonly ILogger<EventStoreReadModelProjectionWorker> _logger;
    private readonly IServiceScopeFactory _scopeFactory;
    private EventStorePersistentSubscriptionsClient? _persistentSubscriptionsClient;

    public EventStoreReadModelProjectionWorker(
        IConfiguration configuration,
        IServiceScopeFactory scopeFactory,
        ILogger<EventStoreReadModelProjectionWorker> logger)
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

        // Use modern EventStoreDB gRPC clients so worker runs against latest EventStoreDB images.
        var settings = EventStoreClientSettings.Create(connectionString);
        _persistentSubscriptionsClient = new EventStorePersistentSubscriptionsClient(settings);

        var readModelSection = _configuration.GetSection("EventStoreReadModel");
        var streamName = readModelSection["Stream"] ?? "$ce-customers";
        var groupName = readModelSection["GroupName"] ?? "serviceb-customers-readmodel";
        var autoCreateGroup = readModelSection.GetValue<bool?>("AutoCreateGroup") ?? true;
        var maxRetryBeforePark = readModelSection.GetValue<int?>("MaxRetryBeforePark") ?? 5;

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                // Ensure demo subscription group exists to avoid manual setup errors.
                if (autoCreateGroup)
                {
                    await EnsurePersistentSubscriptionGroupExistsAsync(streamName, groupName, stoppingToken);
                }

                var droppedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

                // Connect to an existing persistent subscription group (created in EventStoreDB UI or auto-created here).
                await _persistentSubscriptionsClient.SubscribeToStreamAsync(
                    streamName,
                    groupName,
                    async (subscription, resolvedEvent, retryCount, ct) =>
                    {
                        await HandleEventAsync(subscription, resolvedEvent, maxRetryBeforePark, retryCount ?? 0, ct);
                    },
                    (subscription, reason, exception) =>
                    {
                        _logger.LogWarning(exception, "Persistent subscription dropped. Stream: {Stream}, Group: {Group}, Reason: {Reason}", streamName, groupName, reason);
                        droppedTcs.TrySetResult();
                    },
                    cancellationToken: stoppingToken);

                _logger.LogInformation(
                    "Persistent subscription connected. Stream: {Stream}, Group: {Group}, MaxRetryBeforePark: {MaxRetryBeforePark}",
                    streamName,
                    groupName,
                    maxRetryBeforePark);

                // Keep running until cancellation or subscription drop, then reconnect automatically.
                await Task.WhenAny(droppedTcs.Task, Task.Delay(System.Threading.Timeout.Infinite, stoppingToken));
            }
            catch (PersistentSubscriptionNotFoundException ex)
            {
                _logger.LogWarning(
                    ex,
                    "Persistent subscription group not found. Stream: {Stream}, Group: {Group}. Create it in EventStoreDB UI or enable DemoPersistentSubscription:AutoCreateGroup.",
                    streamName,
                    groupName);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Persistent subscription connection failed. Retrying in {RetryDelayMs} ms", retryDelayMs);
            }

            if (!stoppingToken.IsCancellationRequested)
            {
                await Task.Delay(retryDelayMs, stoppingToken);
            }
        }
    }

    private async Task EnsurePersistentSubscriptionGroupExistsAsync(
        string streamName,
        string groupName,
        CancellationToken cancellationToken)
    {
        try
        {
            // Resolve category links so projector receives original customer events instead of `$>` link events.
            var settings = new PersistentSubscriptionSettings(startFrom: StreamPosition.Start, resolveLinkTos: true);
            await _persistentSubscriptionsClient!.CreateAsync(streamName, groupName, settings, cancellationToken: cancellationToken);
            _logger.LogInformation("Persistent subscription group created. Stream: {Stream}, Group: {Group}", streamName, groupName);
        }
        catch (RpcException ex) when (ex.StatusCode == StatusCode.AlreadyExists)
        {
            _logger.LogDebug("Persistent subscription group already exists. Stream: {Stream}, Group: {Group}", streamName, groupName);
        }
    }

    private async Task HandleEventAsync(
        PersistentSubscription subscription,
        ResolvedEvent resolvedEvent,
        int maxRetryBeforePark,
        int currentRetryCount,
        CancellationToken cancellationToken)
    {
        var eventId = resolvedEvent.Event.EventId.ToString();

        try
        {
            // Parse and validate event payload as a real consumer would do before projecting/processing.
            var payload = Encoding.UTF8.GetString(resolvedEvent.Event.Data.Span);
            var eventNumber = checked((long)resolvedEvent.Event.EventNumber.ToUInt64());
            var customerIdForLog = Guid.Empty;

            await using var scope = _scopeFactory.CreateAsyncScope();
            var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();

            // Idempotency is enforced by event id in projector tracking table.
            var alreadyProcessed = await db.ProcessedMessages
                .AnyAsync(x => x.EventId == eventId, cancellationToken);
            if (alreadyProcessed)
            {
                subscription.Ack(resolvedEvent);
                return;
            }

            if (resolvedEvent.Event.EventType == nameof(CustomerDeleted))
            {
                var deleted = JsonSerializer.Deserialize<CustomerDeleted>(payload)
                    ?? throw new JsonException("CustomerDeleted payload is invalid.");

                if (deleted.CustomerId == Guid.Empty)
                {
                    throw new PermanentProcessingException("CustomerId is required.");
                }

                customerIdForLog = deleted.CustomerId;

                // Delete projection row when delete event is applied.
                var existingDeleted = await db.Customers.FirstOrDefaultAsync(x => x.CustomerId == deleted.CustomerId, cancellationToken);
                if (existingDeleted is not null)
                {
                    // Prevent older replayed deletes from removing newer state.
                    if (eventNumber <= existingDeleted.LastAppliedEventNumber)
                    {
                        goto MarkProcessed;
                    }

                    db.Customers.Remove(existingDeleted);
                }
            }
            else
            {
                var input = ExtractProjectionInput(resolvedEvent.Event.EventType, payload);
                ValidateInput(input);
                customerIdForLog = input.CustomerId;

                var existing = await db.Customers.FirstOrDefaultAsync(x => x.CustomerId == input.CustomerId, cancellationToken);
                if (existing is null)
                {
                    db.Customers.Add(new CustomerCreated
                    {
                        CustomerId = input.CustomerId,
                        Name = input.Name,
                        Email = input.Email,
                        LastAppliedEventNumber = eventNumber
                    });
                }
                else
                {
                    // Monotonic ordering guard: skip stale events that arrive after newer ones.
                    if (eventNumber <= existing.LastAppliedEventNumber)
                    {
                        goto MarkProcessed;
                    }

                    existing.Name = input.Name;
                    existing.Email = input.Email;
                    existing.LastAppliedEventNumber = eventNumber;
                }
            }

        MarkProcessed:

            db.ProcessedMessages.Add(new ProcessedMessage
            {
                EventId = eventId,
                ProcessedAtUtc = DateTime.UtcNow
            });

            await db.SaveChangesAsync(cancellationToken);

            subscription.Ack(resolvedEvent);
            _logger.LogInformation(
                "Message acknowledged. EventType: {EventType}, EventNumber: {EventNumber}, CustomerId: {CustomerId}",
                resolvedEvent.Event.EventType,
                resolvedEvent.Event.EventNumber,
                customerIdForLog);

            await Task.CompletedTask;
        }
        catch (PermanentProcessingException ex)
        {
            // Permanent failures are parked immediately as poison messages.
            subscription.Nack(PersistentSubscriptionNakEventAction.Park, ex.Message, resolvedEvent);
            _logger.LogWarning(
                ex,
                "Message parked due to permanent failure. EventType: {EventType}, EventNumber: {EventNumber}",
                resolvedEvent.Event.EventType,
                resolvedEvent.Event.EventNumber);
        }
        catch (JsonException ex)
        {
            // Malformed payload is also a poison message and should be parked directly.
            subscription.Nack(PersistentSubscriptionNakEventAction.Park, "Malformed payload", resolvedEvent);
            _logger.LogWarning(
                ex,
                "Message parked due to malformed payload. EventType: {EventType}, EventNumber: {EventNumber}",
                resolvedEvent.Event.EventType,
                resolvedEvent.Event.EventNumber);
        }
        catch (Exception ex)
        {
            // Transient failures are retried, then parked if max retry threshold is reached.
            if (currentRetryCount + 1 >= maxRetryBeforePark)
            {
                subscription.Nack(PersistentSubscriptionNakEventAction.Park, $"Max retry reached: {ex.Message}", resolvedEvent);
                _logger.LogWarning(
                    ex,
                    "Message parked after max retries. EventType: {EventType}, EventNumber: {EventNumber}, Attempts: {Attempts}",
                    resolvedEvent.Event.EventType,
                    resolvedEvent.Event.EventNumber,
                    currentRetryCount + 1);
                return;
            }

            subscription.Nack(PersistentSubscriptionNakEventAction.Retry, ex.Message, resolvedEvent);
            _logger.LogWarning(
                ex,
                "Message retry requested. EventType: {EventType}, EventNumber: {EventNumber}, Attempt: {Attempt}/{MaxRetry}",
                resolvedEvent.Event.EventType,
                resolvedEvent.Event.EventNumber,
                currentRetryCount + 1,
                maxRetryBeforePark);
        }
    }

    private static CustomerProjectionInput ExtractProjectionInput(string eventType, string payload)
    {
        if (eventType == nameof(CustomerCreated))
        {
            var created = JsonSerializer.Deserialize<CustomerCreated>(payload)
                ?? throw new JsonException("CustomerCreated payload is invalid.");

            return new CustomerProjectionInput(created.CustomerId, created.Name, created.Email);
        }

        if (eventType == nameof(CustomerUpdated))
        {
            var updated = JsonSerializer.Deserialize<CustomerUpdated>(payload)
                ?? throw new JsonException("CustomerUpdated payload is invalid.");

            return new CustomerProjectionInput(updated.CustomerId, updated.Name, updated.Email);
        }

        throw new PermanentProcessingException($"Unsupported event type: {eventType}");
    }

    private static void ValidateInput(CustomerProjectionInput input)
    {
        // Typical permanent validation failures in production should be parked immediately.
        if (input.CustomerId == Guid.Empty)
        {
            throw new PermanentProcessingException("CustomerId is required.");
        }

        if (string.IsNullOrWhiteSpace(input.Name))
        {
            throw new PermanentProcessingException("Name is required.");
        }

        if (string.IsNullOrWhiteSpace(input.Email))
        {
            throw new PermanentProcessingException("Email is required.");
        }

        try
        {
            _ = new MailAddress(input.Email);
        }
        catch
        {
            throw new PermanentProcessingException("Email format is invalid.");
        }
    }

    private sealed record CustomerProjectionInput(Guid CustomerId, string Name, string Email);

    private sealed class PermanentProcessingException : Exception
    {
        public PermanentProcessingException(string message) : base(message)
        {
        }
    }
}
