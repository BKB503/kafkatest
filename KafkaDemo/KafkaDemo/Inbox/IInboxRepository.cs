namespace KafkaDemo.Inbox;

/// <summary>
/// The Inbox pattern prevents duplicate processing of messages.
/// When a message is consumed, its ID is recorded in the inbox table.
/// Before processing, we check if it's already been handled.
///
/// This gives exactly-once processing semantics even with at-least-once delivery.
///
/// SQL table schema:
/// CREATE TABLE InboxMessages (
///     MessageId    NVARCHAR(256)  PRIMARY KEY,
///     Topic        NVARCHAR(256)  NOT NULL,
///     ReceivedAt   DATETIME2      NOT NULL DEFAULT GETUTCDATE(),
///     ProcessedAt  DATETIME2      NULL
/// );
/// </summary>
public interface IInboxRepository
{
    /// <summary>Returns true if the message has already been processed.</summary>
    Task<bool> ExistsAsync(string messageId, CancellationToken ct = default);

    /// <summary>Records the message as processed. Call AFTER successful handling.</summary>
    Task MarkProcessedAsync(string messageId, string topic, CancellationToken ct = default);
}

/// <summary>
/// In-memory implementation for demonstration.
/// Replace with EF Core / Dapper writing to real inbox table.
/// </summary>
public class InMemoryInboxRepository : IInboxRepository
{
    private readonly HashSet<string> _processed = new();
    private readonly SemaphoreSlim _lock = new(1, 1);

    public async Task<bool> ExistsAsync(string messageId, CancellationToken ct = default)
    {
        await _lock.WaitAsync(ct);
        try { return _processed.Contains(messageId); }
        finally { _lock.Release(); }
    }

    public async Task MarkProcessedAsync(string messageId, string topic, CancellationToken ct = default)
    {
        await _lock.WaitAsync(ct);
        try { _processed.Add(messageId); }
        finally { _lock.Release(); }
    }
}
