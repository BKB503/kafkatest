using System.Text.Json;
using Confluent.Kafka;
using KafkaDemo.Interfaces;
using KafkaDemo.Models;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace KafkaDemo.Services;

public class KafkaConsumer<T> : IKafkaConsumer<T>, IDisposable
{
    private readonly IConsumer<string, string> _consumer;
    private readonly KafkaSettings _settings;
    private readonly ILogger<KafkaConsumer<T>> _logger;
    private bool _disposed;

    public KafkaConsumer(IOptions<KafkaSettings> settings, ILogger<KafkaConsumer<T>> logger)
        : this(settings, logger, null)
    {
    }

    // Constructor for testing — allows injecting a mock consumer
    public KafkaConsumer(IOptions<KafkaSettings> settings, ILogger<KafkaConsumer<T>> logger, IConsumer<string, string>? consumer)
    {
        _settings = settings.Value;
        _logger = logger;
        _consumer = consumer ?? BuildConsumer();
    }

    private IConsumer<string, string> BuildConsumer()
    {
        var config = new ConsumerConfig
        {
            BootstrapServers = _settings.BootstrapServers,
            GroupId = _settings.GroupId,
            AutoOffsetReset = Enum.Parse<AutoOffsetReset>(_settings.AutoOffsetReset, ignoreCase: true),
            EnableAutoCommit = _settings.EnableAutoCommit
        };

        return new ConsumerBuilder<string, string>(config).Build();
    }

    public async Task ConsumeAsync(
        string topic,
        Func<T, Task> messageHandler,
        CancellationToken cancellationToken = default)
    {
        _consumer.Subscribe(topic);
        _logger.LogInformation("Subscribed to topic {Topic}", topic);

        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                var consumeResult = _consumer.Consume(cancellationToken);

                if (consumeResult?.Message?.Value is null)
                    continue;

                try
                {
                    var message = JsonSerializer.Deserialize<T>(consumeResult.Message.Value);

                    if (message is null)
                    {
                        _logger.LogWarning("Failed to deserialize message at offset {Offset}", consumeResult.Offset);
                        continue;
                    }

                    _logger.LogInformation(
                        "Consumed message from topic {Topic}, partition {Partition}, offset {Offset}",
                        consumeResult.Topic, consumeResult.Partition, consumeResult.Offset);

                    await messageHandler(message);

                    if (!_settings.EnableAutoCommit)
                        _consumer.Commit(consumeResult);
                }
                catch (JsonException ex)
                {
                    _logger.LogError(ex, "Failed to deserialize message. Raw value: {Value}", consumeResult.Message.Value);
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Error processing message at offset {Offset}", consumeResult.Offset);
                    throw;
                }
            }
        }
        catch (OperationCanceledException)
        {
            _logger.LogInformation("Consumer cancelled for topic {Topic}", topic);
        }
        finally
        {
            _consumer.Close();
        }
    }

    public void Dispose()
    {
        if (_disposed) return;
        _consumer.Dispose();
        _disposed = true;
    }
}
