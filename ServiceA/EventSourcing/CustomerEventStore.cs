using System.Net;
using System.Text.Json;
using EventStore.ClientAPI;
using EventStore.ClientAPI.Exceptions;
using EventStore.ClientAPI.SystemData;
using SharedModels;
using ServiceA.Contracts;

namespace ServiceA.EventSourcing;

public class CustomerEventStore
{
    private const string CustomerStreamName = "customers";
    private readonly string _eventStoreConnectionString;
    private readonly int _retryCount;
    private readonly int _retryDelayMs;
    private readonly int _connectTimeoutMs;

    public CustomerEventStore(IConfiguration configuration)
    {
        _eventStoreConnectionString = configuration.GetSection("EventStore")["ConnectionString"]
            ?? "tcp://admin:changeit@localhost:1113";

        // Retry helps when EventStoreDB is still starting or temporary disconnect happens.
        var eventStoreSection = configuration.GetSection("EventStore");
        _retryCount = eventStoreSection.GetValue<int?>("RetryCount") ?? 3;
        _retryDelayMs = eventStoreSection.GetValue<int?>("RetryDelayMs") ?? 1000;
        _connectTimeoutMs = eventStoreSection.GetValue<int?>("ConnectTimeoutMs") ?? 3000;
    }

    private async Task<IEventStoreConnection> CreateConnectionAsync(CancellationToken cancellationToken = default)
    {
        var eventStoreUri = new Uri(_eventStoreConnectionString);
        var userInfo = eventStoreUri.UserInfo?.Split(':', 2);
        var userName = userInfo is { Length: > 0 } && !string.IsNullOrWhiteSpace(userInfo[0])
            ? Uri.UnescapeDataString(userInfo[0])
            : "admin";
        var password = userInfo is { Length: > 1 }
            ? Uri.UnescapeDataString(userInfo[1])
            : "changeit";

        var connectionSettings = ConnectionSettings.Create()
            .DisableTls()
            .DisableServerCertificateValidation()
            .SetDefaultUserCredentials(new UserCredentials(userName, password))
            .KeepReconnecting()
            .KeepRetrying();

        Exception? lastException = null;

        for (var attempt = 1; attempt <= _retryCount + 1; attempt++)
        {
            cancellationToken.ThrowIfCancellationRequested();

            try
            {
                // Prefer IPv4 loopback for localhost to avoid slow IPv6 DNS/connect path.
                var ipAddress = string.Equals(eventStoreUri.Host, "localhost", StringComparison.OrdinalIgnoreCase)
                    ? IPAddress.Loopback
                    : Dns.GetHostAddresses(eventStoreUri.Host).First();

                var endPoint = new IPEndPoint(ipAddress, eventStoreUri.Port > 0 ? eventStoreUri.Port : 1113);
                var connection = EventStoreConnection.Create(
                    connectionSettings,
                    endPoint,
                    connectionName: $"ServiceA-{Guid.NewGuid()}");

                var connectTask = connection.ConnectAsync();
                var timeoutTask = Task.Delay(_connectTimeoutMs, cancellationToken);

                if (await Task.WhenAny(connectTask, timeoutTask) != connectTask)
                {
                    throw new TimeoutException($"EventStore connect timeout after {_connectTimeoutMs} ms.");
                }

                await connectTask;
                return connection;
            }
            catch (Exception ex)
            {
                lastException = ex;

                if (attempt > _retryCount)
                {
                    break;
                }

                await Task.Delay(_retryDelayMs, cancellationToken);
            }
        }

        throw new InvalidOperationException("Failed to connect to EventStoreDB.", lastException);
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

    private async Task AppendEventAsync(string eventType, object payload, CancellationToken cancellationToken)
    {
        var eventData = new EventData(
            Guid.NewGuid(),
            eventType,
            isJson: true,
            data: JsonSerializer.SerializeToUtf8Bytes(payload),
            metadata: null);

        Exception? lastException = null;

        for (var attempt = 1; attempt <= _retryCount + 1; attempt++)
        {
            cancellationToken.ThrowIfCancellationRequested();

            try
            {
                using var eventStoreConnection = await CreateConnectionAsync(cancellationToken);
                await eventStoreConnection.AppendToStreamAsync(CustomerStreamName, ExpectedVersion.Any, eventData);
                return;
            }
            catch (Exception ex) when (ex is ConnectionClosedException or ObjectDisposedException)
            {
                lastException = ex;

                if (attempt > _retryCount)
                {
                    break;
                }

                await Task.Delay(_retryDelayMs, cancellationToken);
            }
        }

        throw new InvalidOperationException("Failed to append event to EventStoreDB.", lastException);
    }

    public async Task<IReadOnlyList<CustomerCreated>> GetCustomersAsync(CancellationToken cancellationToken = default)
    {
        // Build projection by replaying create/update events keyed by stable CustomerId.
        var customersById = new Dictionary<Guid, CustomerCreated>();
        long nextEventNumber = StreamPosition.Start;

        while (!cancellationToken.IsCancellationRequested)
        {
            StreamEventsSlice eventSlice;
            Exception? lastException = null;

            for (var attempt = 1; attempt <= _retryCount + 1; attempt++)
            {
                cancellationToken.ThrowIfCancellationRequested();

                try
                {
                    using var eventStoreConnection = await CreateConnectionAsync(cancellationToken);

                    eventSlice = await eventStoreConnection.ReadStreamEventsForwardAsync(
                        CustomerStreamName,
                        nextEventNumber,
                        200,
                        false);

                    if (eventSlice.Status == SliceReadStatus.StreamNotFound)
                    {
                        return customersById.Values.OrderBy(x => x.Name).ToList();
                    }

                    foreach (var resolvedEvent in eventSlice.Events)
                    {
                        if (resolvedEvent.Event.EventType == nameof(CustomerCreated))
                        {
                            var created = JsonSerializer.Deserialize<CustomerCreatedEvent>(resolvedEvent.Event.Data);
                            if (created is null)
                            {
                                continue;
                            }

                            customersById[created.CustomerId] = new CustomerCreated
                            {
                                CustomerId = created.CustomerId,
                                Name = created.Name,
                                Email = created.Email
                            };
                        }
                        else if (resolvedEvent.Event.EventType == nameof(CustomerUpdated))
                        {
                            var updated = JsonSerializer.Deserialize<CustomerUpdatedEvent>(resolvedEvent.Event.Data);
                            if (updated is null)
                            {
                                continue;
                            }

                            if (customersById.TryGetValue(updated.CustomerId, out var existing))
                            {
                                existing.Name = updated.Name;
                                existing.Email = updated.Email;
                            }
                        }
                    }

                    if (eventSlice.IsEndOfStream)
                    {
                        return customersById.Values.OrderBy(x => x.Name).ToList();
                    }

                    nextEventNumber = eventSlice.NextEventNumber;
                    break;
                }
                catch (Exception ex) when (ex is ConnectionClosedException or ObjectDisposedException)
                {
                    lastException = ex;

                    if (attempt > _retryCount)
                    {
                        throw new InvalidOperationException("Failed to read events from EventStoreDB.", lastException);
                    }

                    await Task.Delay(_retryDelayMs, cancellationToken);
                }
            }
        }

        return customersById.Values.OrderBy(x => x.Name).ToList();
    }
}
