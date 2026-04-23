using KafkaDemo.Interfaces;
using KafkaDemo.Models;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace KafkaDemo.Services;

public class OrderConsumerService : BackgroundService
{
    private readonly IKafkaConsumer<OrderEvent> _consumer;
    private readonly KafkaSettings _settings;
    private readonly ILogger<OrderConsumerService> _logger;

    public OrderConsumerService(
        IKafkaConsumer<OrderEvent> consumer,
        IOptions<KafkaSettings> settings,
        ILogger<OrderConsumerService> logger)
    {
        _consumer = consumer;
        _settings = settings.Value;
        _logger = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("Order consumer service starting...");

        await _consumer.ConsumeAsync(
            _settings.Topic,
            HandleOrderAsync,
            stoppingToken);
    }

    private async Task HandleOrderAsync(OrderEvent order)
    {
        _logger.LogInformation(
            "Processing order {OrderId} for customer {CustomerId}, amount: {Amount}",
            order.OrderId, order.CustomerId, order.TotalAmount);

        // Add your business logic here
        // e.g. update DB, send email, trigger fulfilment
        await Task.Delay(10); // simulate async work
    }
}
