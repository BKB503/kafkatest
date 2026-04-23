using KafkaDemo.Models;

namespace KafkaDemo.Interfaces;

public interface IKafkaProducer<T>
{
    Task<bool> ProduceAsync(string topic, string key, T message, CancellationToken cancellationToken = default);
    Task<bool> ProduceAsync(string topic, string key, T message, Dictionary<string, string> headers, CancellationToken cancellationToken = default);
}
