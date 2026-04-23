namespace KafkaDemo.Outbox;

/// <summary>
/// Represents a message stored in the outbox table before being published to Kafka.
/// The outbox table lives in the same database as your business data,
/// so both are written in a single transaction — guaranteeing consistency.
/// </summary>
public class OutboxMessage
{
    public Guid Id { get; init; } = Guid.NewGuid();
    public string Topic { get; init; } = string.Empty;
    public string MessageKey { get; init; } = string.Empty;
    public string Payload { get; init; } = string.Empty;
    public string EventType { get; init; } = string.Empty;
    public string AggregateId { get; init; } = string.Empty;
    public string AggregateType { get; init; } = string.Empty;
    public DateTime CreatedAt { get; init; } = DateTime.UtcNow;
    public DateTime? ProcessedAt { get; set; }
    public int RetryCount { get; set; }
    public string? LastError { get; set; }
    public OutboxStatus Status { get; set; } = OutboxStatus.Pending;
}

public enum OutboxStatus
{
    Pending,
    Published,
    Failed
}
