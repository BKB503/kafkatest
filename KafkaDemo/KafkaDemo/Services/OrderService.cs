using KafkaDemo.Interfaces;
using KafkaDemo.Models;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace KafkaDemo.Services;

public class OrderService
{
    private readonly IKafkaProducer<OrderEvent> _producer;
    private readonly KafkaSettings _settings;
    private readonly ILogger<OrderService> _logger;

    public OrderService(
        IKafkaProducer<OrderEvent> producer,
        IOptions<KafkaSettings> settings,
        ILogger<OrderService> logger)
    {
        _producer = producer;
        _settings = settings.Value;
        _logger = logger;
    }

    public async Task<bool> PlaceOrderAsync(OrderEvent order, CancellationToken cancellationToken = default)
    {
        _logger.LogInformation("Placing order {OrderId} for customer {CustomerId}", order.OrderId, order.CustomerId);

        var headers = new Dictionary<string, string>
        {
            ["event-type"] = "order-placed",
            ["source"] = "order-service",
            ["correlation-id"] = Guid.NewGuid().ToString()
        };

        var success = await _producer.ProduceAsync(
            _settings.Topic,
            order.OrderId,
            order,
            headers,
            cancellationToken);

        if (success)
            _logger.LogInformation("Order {OrderId} published successfully", order.OrderId);
        else
            _logger.LogWarning("Failed to publish order {OrderId}", order.OrderId);

        return success;
    }

    public async Task ProcessOrdersAsync(Func<OrderEvent, Task> handler, CancellationToken cancellationToken = default)
    {
        // This would use IKafkaConsumer — shown separately via OrderConsumerService
        await Task.CompletedTask;
    }
}
