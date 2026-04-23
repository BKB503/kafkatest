using Confluent.Kafka;
using KafkaDemo.Models;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace KafkaDemo.Outbox;

/// <summary>
/// Background relay that polls the outbox table and publishes
/// pending messages to Kafka. Runs on a configurable interval.
///
/// Flow:
///   1. Your domain service writes OrderEvent + OutboxMessage in ONE DB transaction
///   2. This relay polls for Pending outbox messages
///   3. It publishes each one to Kafka
///   4. On success → marks as Published
///   5. On failure → increments retry count, marks Failed after max retries
/// </summary>
public class OutboxPublisher : BackgroundService
{
    private readonly IOutboxRepository _repository;
    private readonly IProducer<string, string> _producer;
    private readonly ILogger<OutboxPublisher> _logger;
    private readonly TimeSpan _pollingInterval = TimeSpan.FromSeconds(5);

    public OutboxPublisher(
        IOutboxRepository repository,
        IOptions<KafkaSettings> settings,
        ILogger<OutboxPublisher> logger,
        IProducer<string, string>? producer = null)
    {
        _repository = repository;
        _logger     = logger;
        _producer   = producer ?? BuildProducer(settings.Value);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _logger.LogInformation("Outbox publisher starting...");

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await PublishPendingAsync(stoppingToken);
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Outbox publisher encountered an error");
            }

            await Task.Delay(_pollingInterval, stoppingToken);
        }
    }

    private async Task PublishPendingAsync(CancellationToken ct)
    {
        var pending = await _repository.GetPendingAsync(batchSize: 50, ct);

        if (!pending.Any()) return;

        _logger.LogInformation("Processing {Count} pending outbox messages", pending.Count);

        foreach (var outboxMsg in pending)
        {
            try
            {
                var result = await _producer.ProduceAsync(
                    outboxMsg.Topic,
                    new Message<string, string>
                    {
                        Key   = outboxMsg.MessageKey,
                        Value = outboxMsg.Payload,
                        Headers = new Headers
                        {
                            { "event-type",    Encode(outboxMsg.EventType) },
                            { "aggregate-id",  Encode(outboxMsg.AggregateId) },
                            { "outbox-id",     Encode(outboxMsg.Id.ToString()) }
                        }
                    },
                    ct);

                if (result.Status == PersistenceStatus.Persisted)
                {
                    await _repository.MarkPublishedAsync(outboxMsg.Id, ct);
                    _logger.LogDebug("Outbox message {Id} published to {Topic}", outboxMsg.Id, outboxMsg.Topic);
                }
                else
                {
                    await _repository.MarkFailedAsync(outboxMsg.Id, "Not persisted", ct);
                }
            }
            catch (Exception ex)
            {
                _logger.LogError(ex, "Failed to publish outbox message {Id}", outboxMsg.Id);
                await _repository.MarkFailedAsync(outboxMsg.Id, ex.Message, ct);
            }
        }
    }

    private static byte[] Encode(string s) => System.Text.Encoding.UTF8.GetBytes(s);

    private static IProducer<string, string> BuildProducer(KafkaSettings settings) =>
        new ProducerBuilder<string, string>(new ProducerConfig
        {
            BootstrapServers  = settings.BootstrapServers,
            Acks              = Acks.All,
            EnableIdempotence = true
        }).Build();
}
