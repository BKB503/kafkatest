using System.Text.Json;
using KafkaDemo.Models;
using KafkaDemo.Outbox;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace KafkaDemo.Services;

/// <summary>
/// Order service that uses the Outbox pattern.
///
/// Instead of publishing directly to Kafka (which can fail or be inconsistent
/// with the DB write), we write the event to an outbox table in the SAME
/// transaction as the business data. The OutboxPublisher relay then picks it up.
///
/// This guarantees: if the order is saved → the event will eventually be published.
/// Even if Kafka is down or the app crashes mid-flight.
/// </summary>
public class TransactionalOrderService
{
    private readonly IOutboxRepository _outbox;
    private readonly KafkaSettings _settings;
    private readonly ILogger<TransactionalOrderService> _logger;

    public TransactionalOrderService(
        IOutboxRepository outbox,
        IOptions<KafkaSettings> settings,
        ILogger<TransactionalOrderService> logger)
    {
        _outbox   = outbox;
        _settings = settings.Value;
        _logger   = logger;
    }

    /// <summary>
    /// Places an order by:
    ///   1. Saving the order to the database (simulated here)
    ///   2. Writing the OrderEvent to the outbox table — in the SAME transaction
    ///
    /// The OutboxPublisher background service will pick up and relay the event to Kafka.
    /// </summary>
    public async Task PlaceOrderAsync(OrderEvent order, CancellationToken ct = default)
    {
        // In a real implementation, wrap these in a DB transaction:
        // using var tx = await dbContext.Database.BeginTransactionAsync(ct);
        // try
        // {
        //     dbContext.Orders.Add(order);       // save business data
        //     dbContext.OutboxMessages.Add(...);  // save outbox record
        //     await dbContext.SaveChangesAsync(ct);
        //     await tx.CommitAsync(ct);
        // }
        // catch { await tx.RollbackAsync(ct); throw; }

        _logger.LogInformation("Saving order {OrderId} with outbox entry", order.OrderId);

        var outboxMessage = new OutboxMessage
        {
            Topic         = _settings.Topic,
            MessageKey    = order.OrderId,
            Payload       = JsonSerializer.Serialize(order),
            EventType     = "OrderPlaced",
            AggregateId   = order.OrderId,
            AggregateType = "Order"
        };

        // Simulates saving both in one transaction
        await SaveOrderToDbAsync(order, ct);
        await _outbox.SaveAsync(outboxMessage, ct);

        _logger.LogInformation(
            "Order {OrderId} saved. Outbox message {OutboxId} queued for relay",
            order.OrderId, outboxMessage.Id);
    }

    private static Task SaveOrderToDbAsync(OrderEvent order, CancellationToken ct)
    {
        // Replace with: await dbContext.SaveChangesAsync(ct)
        return Task.CompletedTask;
    }
}
