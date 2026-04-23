using KafkaDemo.Inbox;
using KafkaDemo.Models;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using KafkaDemo.Interfaces;

namespace KafkaDemo.Services;

/// <summary>
/// Consumer that uses the Inbox pattern for exactly-once processing.
/// Even if Kafka delivers the same message twice (at-least-once),
/// the inbox deduplication ensures the handler runs only once per message.
///
/// Message ID is read from the Kafka message key (or a header if preferred).
/// </summary>
public class IdempotentOrderConsumerService : BackgroundService
{
    private readonly IKafkaConsumer<OrderEvent> _consumer;
    private readonly IInboxRepository _inbox;
    private readonly KafkaSettings _settings;
    private readonly ILogger<IdempotentOrderConsumerService> _logger;

    public IdempotentOrderConsumerService(
        IKafkaConsumer<OrderEvent> consumer,
        IInboxRepository inbox,
        IOptions<KafkaSettings> settings,
        ILogger<IdempotentOrderConsumerService> logger)
    {
        _consumer = consumer;
        _inbox    = inbox;
        _settings = settings.Value;
        _logger   = logger;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await _consumer.ConsumeAsync(_settings.Topic, HandleAsync, stoppingToken);
    }

    private async Task HandleAsync(OrderEvent order)
    {
        // Use OrderId as the deduplication key
        if (await _inbox.ExistsAsync(order.OrderId))
        {
            _logger.LogWarning("Duplicate message detected for OrderId {OrderId} — skipping", order.OrderId);
            return;
        }

        // --- Your business logic here ---
        _logger.LogInformation(
            "Processing order {OrderId} for customer {CustomerId}",
            order.OrderId, order.CustomerId);

        await ProcessOrderAsync(order);

        // Mark as processed AFTER successful handling
        await _inbox.MarkProcessedAsync(order.OrderId, _settings.Topic);

        _logger.LogInformation("Order {OrderId} processed and recorded in inbox", order.OrderId);
    }

    private static async Task ProcessOrderAsync(OrderEvent order)
    {
        // Simulate real work: update DB, call downstream service, etc.
        await Task.Delay(10);
    }
}
