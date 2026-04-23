namespace KafkaDemo.Models;

public class KafkaSettings
{
    public const string SectionName = "Kafka";

    public string BootstrapServers { get; init; } = "localhost:9092";
    public string GroupId { get; init; } = "kafka-demo-group";
    public string Topic { get; init; } = "orders";
    public int MessageTimeoutMs { get; init; } = 5000;
    public string AutoOffsetReset { get; init; } = "earliest";
    public bool EnableAutoCommit { get; init; } = false;
}
