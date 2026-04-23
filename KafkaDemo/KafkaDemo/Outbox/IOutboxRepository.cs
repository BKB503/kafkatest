namespace KafkaDemo.Outbox;

public interface IOutboxRepository
{
    Task SaveAsync(OutboxMessage message, CancellationToken ct = default);
    Task<IReadOnlyList<OutboxMessage>> GetPendingAsync(int batchSize = 50, CancellationToken ct = default);
    Task MarkPublishedAsync(Guid id, CancellationToken ct = default);
    Task MarkFailedAsync(Guid id, string error, CancellationToken ct = default);
}

/// <summary>
/// In-memory implementation for demonstration.
/// Replace with EF Core / Dapper writing to a real outbox table.
///
/// SQL table schema:
/// CREATE TABLE OutboxMessages (
///     Id           UNIQUEIDENTIFIER PRIMARY KEY DEFAULT NEWID(),
///     Topic        NVARCHAR(256)    NOT NULL,
///     MessageKey   NVARCHAR(256)    NOT NULL,
///     Payload      NVARCHAR(MAX)    NOT NULL,
///     EventType    NVARCHAR(256)    NOT NULL,
///     AggregateId  NVARCHAR(256)    NOT NULL,
///     AggregateType NVARCHAR(256)   NOT NULL,
///     Status       NVARCHAR(50)     NOT NULL DEFAULT 'Pending',
///     RetryCount   INT              NOT NULL DEFAULT 0,
///     LastError    NVARCHAR(MAX)    NULL,
///     CreatedAt    DATETIME2        NOT NULL DEFAULT GETUTCDATE(),
///     ProcessedAt  DATETIME2        NULL
/// );
/// CREATE INDEX IX_OutboxMessages_Status ON OutboxMessages(Status) WHERE Status = 'Pending';
/// </summary>
public class InMemoryOutboxRepository : IOutboxRepository
{
    private readonly List<OutboxMessage> _store = new();
    private readonly SemaphoreSlim _lock = new(1, 1);

    public async Task SaveAsync(OutboxMessage message, CancellationToken ct = default)
    {
        await _lock.WaitAsync(ct);
        try { _store.Add(message); }
        finally { _lock.Release(); }
    }

    public async Task<IReadOnlyList<OutboxMessage>> GetPendingAsync(int batchSize = 50, CancellationToken ct = default)
    {
        await _lock.WaitAsync(ct);
        try
        {
            return _store
                .Where(m => m.Status == OutboxStatus.Pending)
                .OrderBy(m => m.CreatedAt)
                .Take(batchSize)
                .ToList();
        }
        finally { _lock.Release(); }
    }

    public async Task MarkPublishedAsync(Guid id, CancellationToken ct = default)
    {
        await _lock.WaitAsync(ct);
        try
        {
            var msg = _store.FirstOrDefault(m => m.Id == id);
            if (msg is null) return;
            msg.Status      = OutboxStatus.Published;
            msg.ProcessedAt = DateTime.UtcNow;
        }
        finally { _lock.Release(); }
    }

    public async Task MarkFailedAsync(Guid id, string error, CancellationToken ct = default)
    {
        await _lock.WaitAsync(ct);
        try
        {
            var msg = _store.FirstOrDefault(m => m.Id == id);
            if (msg is null) return;
            msg.RetryCount++;
            msg.LastError = error;
            if (msg.RetryCount >= 5)
                msg.Status = OutboxStatus.Failed;
        }
        finally { _lock.Release(); }
    }
}
