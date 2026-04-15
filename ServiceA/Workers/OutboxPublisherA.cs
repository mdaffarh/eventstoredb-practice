using System.Text;
using Microsoft.EntityFrameworkCore;
using RabbitMQ.Client;
using ServiceA.Data;
using System.Text.Json;
using SharedModels;

namespace ServiceA.Workers;

public class OutboxPublisherA : BackgroundService
{
    private readonly IServiceProvider _serviceProvider;
    private readonly IConfiguration _configuration;

    public OutboxPublisherA(IServiceProvider serviceProvider, IConfiguration configuration)
    {
        _serviceProvider = serviceProvider;
        _configuration = configuration;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // rabbitmq config
        var rabbitSection = _configuration.GetSection("RabbitMQ");
        var exchangeName = rabbitSection["ExchangeName"] ?? "customer_fanout";
        var retryCount = rabbitSection.GetValue<int?>("RetryCount") ?? 3;
        var retryDelayMs = rabbitSection.GetValue<int?>("RetryDelayMs") ?? 1000;

        var outboxSection = _configuration.GetSection("Outbox");
        var pollIntervalMs = outboxSection.GetValue<int?>("PollIntervalMs") ?? 2000;
        var batchSize = outboxSection.GetValue<int?>("BatchSize") ?? 20;

        // database config
        var factory = new ConnectionFactory
        {
            HostName = rabbitSection["HostName"] ?? "localhost",
            Port = rabbitSection.GetValue<int?>("Port") ?? AmqpTcpEndpoint.UseDefaultPort,
            UserName = rabbitSection["UserName"] ?? ConnectionFactory.DefaultUser,
            Password = rabbitSection["Password"] ?? ConnectionFactory.DefaultPass
        };

        //
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                using var scope = _serviceProvider.CreateScope();
                var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();

                // Read pending outbox events and publish in small batches.
                var pendingMessages = await db.OutboxMessages
                    .Where(x => x.ProcessedAt == null)
                    .OrderBy(x => x.CreatedAt)
                    .Take(batchSize)
                    .ToListAsync(stoppingToken);

                if (pendingMessages.Count > 0)
                {
                    IConnection? connection = null;
                    IModel? channel = null;

                    // Retry RabbitMQ connection/channel creation before publishing outbox events.
                    for (var attempt = 1; attempt <= retryCount + 1; attempt++)
                    {
                        try
                        {
                            connection = factory.CreateConnection();
                            channel = connection.CreateModel();
                            break;
                        }
                        catch
                        {
                            if (attempt > retryCount)
                            {
                                connection = null;
                                channel = null;
                                break;
                            }

                            await Task.Delay(retryDelayMs, stoppingToken);
                        }
                    }

                    if (connection is null || channel is null)
                    {
                        await Task.Delay(pollIntervalMs, stoppingToken);
                        continue;
                    }

                    // publish the event
                    using (connection)
                    using (channel)
                    {
                        channel.ExchangeDeclare(exchange: exchangeName, type: ExchangeType.Fanout);

                        foreach (var message in pendingMessages)
                        {
                            try
                            {
                                // Publish a typed envelope so consumers can route by event type.
                                var envelope = new IntegrationEventEnvelope
                                {
                                    EventType = message.EventType,
                                    Payload = message.Payload
                                };

                                channel.BasicPublish(
                                    exchange: exchangeName,
                                    routingKey: string.Empty,
                                    basicProperties: null,
                                    body: Encoding.UTF8.GetBytes(JsonSerializer.Serialize(envelope)));

                                message.ProcessedAt = DateTime.UtcNow;
                                message.LastError = null;
                            }
                            catch (Exception ex)
                            {
                                // Keep event in outbox if publishing fails.
                                message.LastError = ex.Message;
                            }
                        }

                        await db.SaveChangesAsync(stoppingToken);
                    }
                }
            }
            catch (Exception)
            {
                // Ignore and retry in next poll cycle.
            }

            try
            {
                await Task.Delay(pollIntervalMs, stoppingToken);
            }
            catch (TaskCanceledException)
            {
                break;
            }
        }
    }
}
