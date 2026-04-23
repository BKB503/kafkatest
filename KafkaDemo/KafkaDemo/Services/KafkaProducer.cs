using System.Text.Json;
using Confluent.Kafka;
using KafkaDemo.Interfaces;
using KafkaDemo.Models;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace KafkaDemo.Services;

public class KafkaProducer<T> : IKafkaProducer<T>, IDisposable
{
    private readonly IProducer<string, string> _producer;
    private readonly KafkaSettings _settings;
    private readonly ILogger<KafkaProducer<T>> _logger;
    private bool _disposed;

    public KafkaProducer(IOptions<KafkaSettings> settings, ILogger<KafkaProducer<T>> logger)
        : this(settings, logger, null)
    {
    }

    // Constructor for testing — allows injecting a mock producer
    public KafkaProducer(IOptions<KafkaSettings> settings, ILogger<KafkaProducer<T>> logger, IProducer<string, string>? producer)
    {
        _settings = settings.Value;
        _logger = logger;
        _producer = producer ?? BuildProducer();
    }

    private IProducer<string, string> BuildProducer()
    {
        var config = new ProducerConfig
        {
            BootstrapServers = _settings.BootstrapServers,
            MessageTimeoutMs = _settings.MessageTimeoutMs,
            Acks = Acks.All,
            EnableIdempotence = true,
            RetryBackoffMs = 100,
            MessageSendMaxRetries = 3
        };

        return new ProducerBuilder<string, string>(config).Build();
    }

    public async Task<bool> ProduceAsync(
        string topic,
        string key,
        T message,
        CancellationToken cancellationToken = default)
        => await ProduceAsync(topic, key, message, new Dictionary<string, string>(), cancellationToken);

    public async Task<bool> ProduceAsync(
        string topic,
        string key,
        T message,
        Dictionary<string, string> headers,
        CancellationToken cancellationToken = default)
    {
        try
        {
            var serialized = JsonSerializer.Serialize(message);

            var kafkaMessage = new Message<string, string>
            {
                Key = key,
                Value = serialized,
                Headers = BuildHeaders(headers)
            };

            var result = await _producer.ProduceAsync(topic, kafkaMessage, cancellationToken);

            _logger.LogInformation(
                "Message produced to topic {Topic}, partition {Partition}, offset {Offset}",
                result.Topic, result.Partition, result.Offset);

            return result.Status == PersistenceStatus.Persisted;
        }
        catch (ProduceException<string, string> ex)
        {
            _logger.LogError(ex, "Failed to produce message to topic {Topic}. Error: {Error}", topic, ex.Error.Reason);
            return false;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Unexpected error producing message to topic {Topic}", topic);
            throw;
        }
    }

    private static Headers BuildHeaders(Dictionary<string, string> headers)
    {
        var kafkaHeaders = new Headers();
        foreach (var (key, value) in headers)
        {
            kafkaHeaders.Add(key, System.Text.Encoding.UTF8.GetBytes(value));
        }
        return kafkaHeaders;
    }

    public void Dispose()
    {
        if (_disposed) return;
        _producer.Flush(TimeSpan.FromSeconds(10));
        _producer.Dispose();
        _disposed = true;
    }
}
