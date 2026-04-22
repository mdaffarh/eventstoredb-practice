using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Microsoft.EntityFrameworkCore;
using System.Text;
using System.Text.Json;
using SharedModels;
using ServiceB.Data;

namespace ServiceB.Workers;

public class CustomerConsumerB : BackgroundService
{
    // Kita menggunakan IServiceProvider untuk menangani lifecycle DbContext yang asinkron
    private readonly IServiceProvider _serviceProvider;
    private readonly IConfiguration _configuration;

    public CustomerConsumerB(IServiceProvider serviceProvider, IConfiguration configuration)
    {
        _serviceProvider = serviceProvider;
        _configuration = configuration;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // Get RabbitMQ configuration from appsetting
        var rabbitSection = _configuration.GetSection("RabbitMQ");
        var exchangeName = rabbitSection["ExchangeName"] ?? "customer_fanout";
        var queueName = rabbitSection["QueueName"] ?? "ServiceB_Queue";
        var retryCount = rabbitSection.GetValue<int?>("RetryCount") ?? 3;
        var retryDelayMs = rabbitSection.GetValue<int?>("RetryDelayMs") ?? 1000;

        var factory = new ConnectionFactory()
        {
            HostName = rabbitSection["HostName"] ?? "localhost",
            Port = rabbitSection.GetValue<int?>("Port") ?? AmqpTcpEndpoint.UseDefaultPort,
            UserName = rabbitSection["UserName"] ?? ConnectionFactory.DefaultUser,
            Password = rabbitSection["Password"] ?? ConnectionFactory.DefaultPass
        };

        IConnection? connection = null;
        IModel? channel = null;

        // Retry RabbitMQ connection/channel creation on startup.
        for (var attempt = 1; attempt <= retryCount + 1 && !stoppingToken.IsCancellationRequested; attempt++)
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
                    return;
                }

                await Task.Delay(retryDelayMs, stoppingToken);
            }
        }

        if (connection is null || channel is null)
        {
            return;
        }

        // publish event
        using (connection)
        using (channel)
        {

            // Pastikan exchange dibuat sebelum di-bind
            channel.ExchangeDeclare(exchange: exchangeName, type: ExchangeType.Fanout);

            channel.QueueDeclare(queue: queueName, durable: true, false, false, null);
            channel.QueueBind(queue: queueName, exchange: exchangeName, routingKey: "");

            var consumer = new EventingBasicConsumer(channel);

            consumer.Received += async (model, ea) =>
            {
                try
                {
                    var body = ea.Body.ToArray();
                    var message = Encoding.UTF8.GetString(body);
                    var envelope = JsonSerializer.Deserialize<IntegrationEventEnvelope>(message);

                    // Backward compatibility for old messages that were plain payload.
                    var eventType = envelope?.EventType ?? nameof(CustomerCreated);
                    var payload = envelope?.Payload ?? message;

                    // Membuat scope agar DbContext tidak tabrakan (thread-safe)
                    using var scope = _serviceProvider.CreateScope();
                    var db = scope.ServiceProvider.GetRequiredService<AppDbContext>();

                    if (eventType == nameof(CustomerCreated))
                    {
                        var customer = JsonSerializer.Deserialize<CustomerCreated>(payload);
                        if (customer is not null)
                        {
                            var customerId = customer.CustomerId == Guid.Empty ? Guid.NewGuid() : customer.CustomerId;
                            var existing = await db.Customers.FirstOrDefaultAsync(x => x.CustomerId == customerId);

                            if (existing is null)
                            {
                                db.Customers.Add(new CustomerCreated
                                {
                                    CustomerId = customerId,
                                    Name = customer.Name
                                });
                            }
                            else
                            {
                                existing.Name = customer.Name;
                            }
                        }
                    }
                    else if (eventType == nameof(CustomerUpdated))
                    {
                        var updated = JsonSerializer.Deserialize<CustomerUpdated>(payload);
                        if (updated is not null)
                        {
                            var existing = await db.Customers.FirstOrDefaultAsync(x => x.CustomerId == updated.CustomerId);
                            if (existing is not null)
                            {
                                existing.Name = updated.Name;
                            }
                        }
                    }

                    await db.SaveChangesAsync();
                    channel.BasicAck(deliveryTag: ea.DeliveryTag, multiple: false);
                }
                catch (Exception ex)
                {
                    Console.WriteLine($"[Critical Error] Gagal memproses pesan: {ex.Message}");
                    channel.BasicNack(deliveryTag: ea.DeliveryTag, multiple: false, requeue: false);
                }
            };

            channel.BasicConsume(queue: queueName, autoAck: false, consumer: consumer);

            try
            {
                await Task.Delay(Timeout.Infinite, stoppingToken);
            }
            catch (TaskCanceledException)
            {
                // Graceful shutdown.
            }
        }
    }
}