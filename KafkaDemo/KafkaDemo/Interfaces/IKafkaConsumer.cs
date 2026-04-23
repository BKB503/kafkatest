namespace KafkaDemo.Interfaces;

public interface IKafkaConsumer<T>
{
    Task ConsumeAsync(string topic, Func<T, Task> messageHandler, CancellationToken cancellationToken = default);
}
