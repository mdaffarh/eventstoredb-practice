using System.Text.Json;
using EventStore.Client;
using SharedModels;
using ServiceA.Contracts;

namespace ServiceA.EventSourcing;

public class CustomerEventStore
{
    private const string LegacyCustomerStreamName = "customers";
    private const string CustomerCategoryStreamName = "$ce-customers";
    private const string ReadModelCommandStreamName = "readmodel-commands";
    private readonly EventStoreClient _eventStoreClient;
    private readonly int _retryCount;
    private readonly int _retryDelayMs;

    public CustomerEventStore(IConfiguration configuration)
    {
        var eventStoreSection = configuration.GetSection("EventStore");
        var connectionString = eventStoreSection["ConnectionString"]
            ?? "esdb://admin:changeit@localhost:2113?tls=false";

        // Shared EventStoreDB client for append/read operations against modern gRPC endpoint.
        var settings = EventStoreClientSettings.Create(connectionString);
        _eventStoreClient = new EventStoreClient(settings);

        // Retry helps when EventStoreDB is still starting or temporary disconnect happens.
        _retryCount = eventStoreSection.GetValue<int?>("RetryCount") ?? 3;
        _retryDelayMs = eventStoreSection.GetValue<int?>("RetryDelayMs") ?? 1000;
    }

    public async Task AppendCustomerCreatedAsync(Guid customerId, CreateCustomerRequest request, CancellationToken cancellationToken = default)
    {
        var customerCreatedEvent = new CustomerCreatedEvent
        {
            CustomerId = customerId,
            Name = request.Name,
            Email = request.Email,
            OccurredAtUtc = DateTime.UtcNow
        };

        await AppendEventAsync(nameof(CustomerCreated), customerCreatedEvent, cancellationToken);
    }

    public async Task AppendCustomerUpdatedAsync(Guid customerId, UpdateCustomerRequest request, CancellationToken cancellationToken = default)
    {
        var customerUpdatedEvent = new CustomerUpdatedEvent
        {
            CustomerId = customerId,
            Name = request.Name,
            Email = request.Email,
            OccurredAtUtc = DateTime.UtcNow
        };

        await AppendEventAsync(nameof(CustomerUpdated), customerUpdatedEvent, cancellationToken);
    }

    public async Task AppendCustomerDeletedAsync(Guid customerId, CancellationToken cancellationToken = default)
    {
        var customerDeletedEvent = new CustomerDeletedEvent
        {
            CustomerId = customerId,
            OccurredAtUtc = DateTime.UtcNow
        };

        await AppendEventAsync(nameof(CustomerDeleted), customerDeletedEvent, cancellationToken);
    }

    public async Task AppendReadModelRebuildRequestedAsync(bool full, string requestedByService, CancellationToken cancellationToken = default)
    {
        var command = new ReadModelRebuildRequested
        {
            RequestId = Guid.NewGuid(),
            Full = full,
            RequestedByService = requestedByService,
            RequestedAtUtc = DateTime.UtcNow
        };

        await AppendEventToStreamAsync(
            ReadModelCommandStreamName,
            nameof(ReadModelRebuildRequested),
            command,
            cancellationToken);
    }

    private async Task AppendEventAsync(string eventType, object payload, CancellationToken cancellationToken)
    {
        var customerStreamName = ResolveCustomerStreamName(payload);

        await AppendEventToStreamAsync(customerStreamName, eventType, payload, cancellationToken);
    }

    private async Task AppendEventToStreamAsync(string streamName, string eventType, object payload, CancellationToken cancellationToken)
    {

        // Append immutable event to stream; retry wraps transient startup/network hiccups.
        var eventData = new EventData(
            Uuid.NewUuid(),
            eventType,
            JsonSerializer.SerializeToUtf8Bytes(payload));

        await ExecuteWithRetryAsync(
            async ct =>
            {
                await _eventStoreClient.AppendToStreamAsync(
                    streamName,
                    StreamState.Any,
                    new[] { eventData },
                    cancellationToken: ct);
            },
            "Failed to append event to EventStoreDB.",
            cancellationToken);
    }

    public async Task<IReadOnlyList<CustomerCreated>> GetCustomersAsync(CancellationToken cancellationToken = default)
    {
        // Build projection by replaying create/update events keyed by stable CustomerId.
        var customersById = new Dictionary<Guid, CustomerCreated>();

        var events = await ReadAllCustomerEventsAsync(cancellationToken);
        foreach (var resolvedEvent in events)
        {
            if (resolvedEvent.Event.EventType == nameof(CustomerCreated))
            {
                var created = JsonSerializer.Deserialize<CustomerCreatedEvent>(resolvedEvent.Event.Data.Span);
                if (created is null || created.CustomerId == Guid.Empty)
                {
                    continue;
                }

                var eventNumber = checked((long)resolvedEvent.Event.EventNumber.ToUInt64());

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
                var updated = JsonSerializer.Deserialize<CustomerUpdatedEvent>(resolvedEvent.Event.Data.Span);
                if (updated is null || updated.CustomerId == Guid.Empty)
                {
                    continue;
                }

                var eventNumber = checked((long)resolvedEvent.Event.EventNumber.ToUInt64());

                if (customersById.TryGetValue(updated.CustomerId, out var existing))
                {
                    // Keep projection monotonic if replay delivers older events after newer ones.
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
                var deleted = JsonSerializer.Deserialize<CustomerDeletedEvent>(resolvedEvent.Event.Data.Span);
                if (deleted is null || deleted.CustomerId == Guid.Empty)
                {
                    continue;
                }

                // Deletion removes customer from current-state projection.
                customersById.Remove(deleted.CustomerId);
            }
        }

        return customersById.Values.OrderBy(x => x.Name).ToList();
    }

    public async Task<IReadOnlyList<CustomerHistoryEntry>> GetCustomerHistoryAsync(Guid customerId, CancellationToken cancellationToken = default)
    {
        // Return full timeline for one customer so API can expose audit/history endpoint.
        var history = new List<CustomerHistoryEntry>();

        var events = await ReadAllCustomerEventsAsync(cancellationToken);
        foreach (var resolvedEvent in events)
        {
            if (resolvedEvent.Event.EventType == nameof(CustomerCreated))
            {
                var created = JsonSerializer.Deserialize<CustomerCreatedEvent>(resolvedEvent.Event.Data.Span);
                if (created is null || created.CustomerId != customerId)
                {
                    continue;
                }

                history.Add(new CustomerHistoryEntry
                {
                    EventType = nameof(CustomerCreated),
                    CustomerId = created.CustomerId,
                    Name = created.Name,
                    Email = created.Email,
                    OccurredAtUtc = created.OccurredAtUtc
                });
            }
            else if (resolvedEvent.Event.EventType == nameof(CustomerUpdated))
            {
                var updated = JsonSerializer.Deserialize<CustomerUpdatedEvent>(resolvedEvent.Event.Data.Span);
                if (updated is null || updated.CustomerId != customerId)
                {
                    continue;
                }

                history.Add(new CustomerHistoryEntry
                {
                    EventType = nameof(CustomerUpdated),
                    CustomerId = updated.CustomerId,
                    Name = updated.Name,
                    Email = updated.Email,
                    OccurredAtUtc = updated.OccurredAtUtc
                });
            }
            else if (resolvedEvent.Event.EventType == nameof(CustomerDeleted))
            {
                var deleted = JsonSerializer.Deserialize<CustomerDeletedEvent>(resolvedEvent.Event.Data.Span);
                if (deleted is null || deleted.CustomerId != customerId)
                {
                    continue;
                }

                history.Add(new CustomerHistoryEntry
                {
                    EventType = nameof(CustomerDeleted),
                    CustomerId = deleted.CustomerId,
                    OccurredAtUtc = deleted.OccurredAtUtc
                });
            }
        }

        return history.OrderBy(x => x.OccurredAtUtc).ToList();
    }

    public async Task<CustomerCreated?> GetCustomerAsOfAsync(Guid customerId, DateTime asOfUtc, CancellationToken cancellationToken = default)
    {
        // Rebuild one customer state up to a specific timestamp (time-travel query).
        var utcAsOf = asOfUtc.Kind == DateTimeKind.Utc ? asOfUtc : asOfUtc.ToUniversalTime();
        CustomerCreated? state = null;

        var events = await ReadAllCustomerEventsAsync(cancellationToken);
        foreach (var resolvedEvent in events)
        {
            if (resolvedEvent.Event.EventType == nameof(CustomerCreated))
            {
                var created = JsonSerializer.Deserialize<CustomerCreatedEvent>(resolvedEvent.Event.Data.Span);
                if (created is null || created.CustomerId != customerId || created.CustomerId == Guid.Empty)
                {
                    continue;
                }

                var occurredAtUtc = created.OccurredAtUtc == default
                    ? resolvedEvent.Event.Created.ToUniversalTime()
                    : created.OccurredAtUtc.ToUniversalTime();

                if (occurredAtUtc > utcAsOf)
                {
                    continue;
                }

                state = new CustomerCreated
                {
                    CustomerId = created.CustomerId,
                    Name = created.Name,
                    Email = created.Email
                };
            }
            else if (resolvedEvent.Event.EventType == nameof(CustomerUpdated))
            {
                var updated = JsonSerializer.Deserialize<CustomerUpdatedEvent>(resolvedEvent.Event.Data.Span);
                if (updated is null || updated.CustomerId != customerId || updated.CustomerId == Guid.Empty)
                {
                    continue;
                }

                var occurredAtUtc = updated.OccurredAtUtc == default
                    ? resolvedEvent.Event.Created.ToUniversalTime()
                    : updated.OccurredAtUtc.ToUniversalTime();

                if (occurredAtUtc > utcAsOf || state is null)
                {
                    continue;
                }

                state.Name = updated.Name;
                state.Email = updated.Email;
            }
            else if (resolvedEvent.Event.EventType == nameof(CustomerDeleted))
            {
                var deleted = JsonSerializer.Deserialize<CustomerDeletedEvent>(resolvedEvent.Event.Data.Span);
                if (deleted is null || deleted.CustomerId != customerId || deleted.CustomerId == Guid.Empty)
                {
                    continue;
                }

                var occurredAtUtc = deleted.OccurredAtUtc == default
                    ? resolvedEvent.Event.Created.ToUniversalTime()
                    : deleted.OccurredAtUtc.ToUniversalTime();

                if (occurredAtUtc > utcAsOf)
                {
                    continue;
                }

                // Once delete is applied in the requested timeline, customer no longer exists.
                state = null;
            }
        }

        return state;
    }

    private async Task<List<ResolvedEvent>> ReadAllCustomerEventsAsync(CancellationToken cancellationToken)
    {
        return await ExecuteWithRetryAsync(
            async ct =>
            {
                var events = new List<ResolvedEvent>();
                try
                {
                    var (streamName, resolveLinkTos) = await ResolveQueryStreamSettingsAsync(ct);
                    var readResult = _eventStoreClient.ReadStreamAsync(
                        Direction.Forwards,
                        streamName,
                        StreamPosition.Start,
                        resolveLinkTos: resolveLinkTos,
                        cancellationToken: ct);

                    await foreach (var resolvedEvent in readResult.WithCancellation(ct))
                    {
                        events.Add(resolvedEvent);
                    }
                }
                catch (StreamNotFoundException)
                {
                    return events;
                }

                return events;
            },
            "Failed to read events from EventStoreDB.",
            cancellationToken);
    }

    private async Task ExecuteWithRetryAsync(
        Func<CancellationToken, Task> action,
        string failureMessage,
        CancellationToken cancellationToken)
    {
        await ExecuteWithRetryAsync(
            async ct =>
            {
                await action(ct);
                return true;
            },
            failureMessage,
            cancellationToken);
    }

    private async Task<T> ExecuteWithRetryAsync<T>(
        Func<CancellationToken, Task<T>> action,
        string failureMessage,
        CancellationToken cancellationToken)
    {
        Exception? lastException = null;

        for (var attempt = 1; attempt <= _retryCount + 1; attempt++)
        {
            cancellationToken.ThrowIfCancellationRequested();

            try
            {
                return await action(cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                lastException = ex;
                if (attempt > _retryCount)
                {
                    break;
                }

                await Task.Delay(_retryDelayMs, cancellationToken);
            }
        }

        throw new InvalidOperationException(failureMessage, lastException);
    }

    private static string ResolveCustomerStreamName(object payload)
    {
        // Use aggregate-specific streams for better per-customer ordering semantics.
        var customerId = payload switch
        {
            CustomerCreatedEvent created => created.CustomerId,
            CustomerUpdatedEvent updated => updated.CustomerId,
            CustomerDeletedEvent deleted => deleted.CustomerId,
            _ => Guid.Empty
        };

        return customerId == Guid.Empty
            ? LegacyCustomerStreamName
            : $"customers-{customerId:D}";
    }

    private async Task<(string StreamName, bool ResolveLinkTos)> ResolveQueryStreamSettingsAsync(CancellationToken cancellationToken)
    {
        try
        {
            // Prefer category stream so replay/rebuild includes every aggregate stream in `customers-*`.
            var probe = _eventStoreClient.ReadStreamAsync(
                Direction.Forwards,
                CustomerCategoryStreamName,
                StreamPosition.Start,
                maxCount: 1,
                cancellationToken: cancellationToken);

            await foreach (var _ in probe.WithCancellation(cancellationToken))
            {
                break;
            }

            // Category stream contains link events (`$>`), so link resolution must be enabled.
            return (CustomerCategoryStreamName, true);
        }
        catch (StreamNotFoundException)
        {
            // Backward compatibility for environments without `$by_category` projection.
            return (LegacyCustomerStreamName, false);
        }
    }
}
