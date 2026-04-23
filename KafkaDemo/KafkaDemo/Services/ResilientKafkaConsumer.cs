using System.Text.Json;
using Confluent.Kafka;
using KafkaDemo.Interfaces;
using KafkaDemo.Models;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace KafkaDemo.Services;

/// <summary>
/// Resilient consumer with:
///   - Configurable retry with exponential back-off
///   - Dead Letter Queue (DLQ) for poison pills
///   - Safe commit with error handling
///   - Structured error context on headers
/// </summary>
public class ResilientKafkaConsumer<T> : IKafkaConsumer<T>, IDisposable
{
    private readonly IConsumer<string, string> _consumer;
    private readonly IProducer<string, string> _dlqProducer;
    private readonly KafkaSettings _settings;
    private readonly ILogger<ResilientKafkaConsumer<T>> _logger;
    private bool _disposed;

    private const int MaxRetries = 3;
    private static readonly TimeSpan[] RetryDelays =
    [
        TimeSpan.FromSeconds(1),
        TimeSpan.FromSeconds(5),
        TimeSpan.FromSeconds(15)
    ];

    public ResilientKafkaConsumer(
        IOptions<KafkaSettings> settings,
        ILogger<ResilientKafkaConsumer<T>> logger,
        IConsumer<string, string>? consumer = null,
        IProducer<string, string>? dlqProducer = null)
    {
        _settings = settings.Value;
        _logger = logger;
        _consumer = consumer ?? BuildConsumer();
        _dlqProducer = dlqProducer ?? BuildDlqProducer();
    }

    public async Task ConsumeAsync(
        string topic,
        Func<T, Task> messageHandler,
        CancellationToken cancellationToken = default)
    {
        _consumer.Subscribe(topic);
        _logger.LogInformation("Resilient consumer subscribed to {Topic}", topic);

        while (!cancellationToken.IsCancellationRequested)
        {
            ConsumeResult<string, string>? consumeResult = null;

            try
            {
                consumeResult = _consumer.Consume(cancellationToken);

                if (consumeResult?.Message?.Value is null)
                    continue;

                await ProcessWithRetryAsync(consumeResult, messageHandler, topic, cancellationToken);

                SafeCommit(consumeResult);
            }
            catch (OperationCanceledException)
            {
                _logger.LogInformation("Consumer shutting down for topic {Topic}", topic);
                break;
            }
            catch (ConsumeException ex)
            {
                _logger.LogError(ex, "Consume error on topic {Topic}: {Reason}", topic, ex.Error.Reason);

                // If the partition is unrecoverable, pause briefly and continue
                if (ex.Error.IsFatal)
                {
                    _logger.LogCritical("Fatal Kafka error — stopping consumer");
                    throw;
                }

                await Task.Delay(TimeSpan.FromSeconds(2), cancellationToken);
            }
        }

        _consumer.Close();
    }

    private async Task ProcessWithRetryAsync(
        ConsumeResult<string, string> consumeResult,
        Func<T, Task> messageHandler,
        string topic,
        CancellationToken cancellationToken)
    {
        T? message;

        // --- Step 1: Deserialise ---
        try
        {
            message = JsonSerializer.Deserialize<T>(consumeResult.Message.Value);

            if (message is null)
            {
                _logger.LogWarning("Null deserialization at offset {Offset} — sending to DLQ", consumeResult.Offset);
                await SendToDlqAsync(consumeResult, topic, "NullDeserialization", "Deserialized to null");
                return;
            }
        }
        catch (JsonException ex)
        {
            // Poison pill — bad JSON will never succeed, send straight to DLQ
            _logger.LogError(ex, "JSON deserialization failed at offset {Offset} — poison pill, sending to DLQ",
                consumeResult.Offset);
            await SendToDlqAsync(consumeResult, topic, "DeserializationFailed", ex.Message);
            return;
        }

        // --- Step 2: Process with retry ---
        var attempt = 0;

        while (true)
        {
            try
            {
                await messageHandler(message);
                return; // success
            }
            catch (Exception ex) when (IsTransient(ex) && attempt < MaxRetries)
            {
                attempt++;
                var delay = RetryDelays[attempt - 1];

                _logger.LogWarning(
                    ex,
                    "Transient error on attempt {Attempt}/{Max} for offset {Offset}. Retrying in {Delay}s",
                    attempt, MaxRetries, consumeResult.Offset, delay.TotalSeconds);

                await Task.Delay(delay, cancellationToken);
            }
            catch (Exception ex)
            {
                // Non-transient OR max retries exceeded — send to DLQ
                _logger.LogError(
                    ex,
                    "Processing failed after {Attempts} attempts at offset {Offset} — sending to DLQ",
                    attempt + 1, consumeResult.Offset);

                await SendToDlqAsync(consumeResult, topic, ex.GetType().Name, ex.Message, attempt + 1);
                return;
            }
        }
    }

    private async Task SendToDlqAsync(
        ConsumeResult<string, string> original,
        string sourceTopic,
        string errorType,
        string errorMessage,
        int retryCount = 0)
    {
        var dlqTopic = $"{sourceTopic}.dlq";

        try
        {
            var headers = new Headers();
            headers.Add("dlq-source-topic",   Encode(sourceTopic));
            headers.Add("dlq-error-type",     Encode(errorType));
            headers.Add("dlq-error-message",  Encode(errorMessage));
            headers.Add("dlq-retry-count",    Encode(retryCount.ToString()));
            headers.Add("dlq-failed-at",      Encode(DateTime.UtcNow.ToString("O")));
            headers.Add("dlq-original-offset",Encode(original.Offset.Value.ToString()));
            headers.Add("dlq-original-partition", Encode(original.Partition.Value.ToString()));

            // Preserve original headers
            if (original.Message.Headers is not null)
                foreach (var h in original.Message.Headers)
                    headers.Add($"original-{h.Key}", h.GetValueBytes());

            await _dlqProducer.ProduceAsync(dlqTopic, new Message<string, string>
            {
                Key     = original.Message.Key,
                Value   = original.Message.Value,
                Headers = headers
            });

            _logger.LogWarning(
                "Message from offset {Offset} sent to DLQ topic {DlqTopic} with error [{ErrorType}]: {ErrorMessage}",
                original.Offset, dlqTopic, errorType, errorMessage);
        }
        catch (Exception ex)
        {
            // DLQ itself failed — log and alert (integrate with alerting here)
            _logger.LogCritical(
                ex,
                "CRITICAL: Failed to send message to DLQ {DlqTopic}. Original offset {Offset} may be lost!",
                dlqTopic, original.Offset);
        }
    }

    private void SafeCommit(ConsumeResult<string, string> result)
    {
        if (_settings.EnableAutoCommit) return;

        try
        {
            _consumer.Commit(result);
        }
        catch (KafkaException ex)
        {
            // Commit failure means the message will be reprocessed on restart
            // This is safe if your handlers are idempotent
            _logger.LogError(
                ex,
                "Failed to commit offset {Offset} on partition {Partition}. " +
                "Message may be reprocessed on restart — ensure handler is idempotent.",
                result.Offset, result.Partition);
        }
    }

    /// <summary>
    /// Determines if an exception is transient (worth retrying).
    /// Extend this with your own transient exception types.
    /// </summary>
    private static bool IsTransient(Exception ex) => ex is
        HttpRequestException or
        TimeoutException or
        TaskCanceledException or
        IOException;

    private static byte[] Encode(string value) =>
        System.Text.Encoding.UTF8.GetBytes(value);

    private IConsumer<string, string> BuildConsumer()
    {
        var config = new ConsumerConfig
        {
            BootstrapServers    = _settings.BootstrapServers,
            GroupId             = _settings.GroupId,
            AutoOffsetReset     = AutoOffsetReset.Earliest,
            EnableAutoCommit    = _settings.EnableAutoCommit,
            // Heartbeat tuning — prevents rebalance during slow processing
            MaxPollIntervalMs   = 300_000,
            SessionTimeoutMs    = 45_000,
            HeartbeatIntervalMs = 3_000
        };

        return new ConsumerBuilder<string, string>(config).Build();
    }

    private IProducer<string, string> BuildDlqProducer()
    {
        var config = new ProducerConfig
        {
            BootstrapServers  = _settings.BootstrapServers,
            Acks              = Acks.All,
            EnableIdempotence = true
        };

        return new ProducerBuilder<string, string>(config).Build();
    }

    public void Dispose()
    {
        if (_disposed) return;
        _dlqProducer.Flush(TimeSpan.FromSeconds(5));
        _dlqProducer.Dispose();
        _consumer.Dispose();
        _disposed = true;
    }
}
