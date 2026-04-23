namespace KafkaDemo.Models;

public class KafkaMessage<T>
{
    public string MessageId { get; init; } = Guid.NewGuid().ToString();
    public string Topic { get; init; } = string.Empty;
    public T? Payload { get; init; }
    public DateTime Timestamp { get; init; } = DateTime.UtcNow;
    public Dictionary<string, string> Headers { get; init; } = new();
}

public class OrderEvent
{
    public string OrderId { get; init; } = string.Empty;
    public string CustomerId { get; init; } = string.Empty;
    public decimal TotalAmount { get; init; }
    public string Status { get; init; } = string.Empty;
    public DateTime CreatedAt { get; init; } = DateTime.UtcNow;
}
