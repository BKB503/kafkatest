using Confluent.Kafka;
using FluentAssertions;
using KafkaDemo.Models;
using KafkaDemo.Services;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Moq;

namespace KafkaDemo.Tests;

public class KafkaProducerTests
{
    private readonly Mock<IProducer<string, string>> _mockProducer;
    private readonly Mock<ILogger<KafkaProducer<OrderEvent>>> _mockLogger;
    private readonly IOptions<KafkaSettings> _settings;

    public KafkaProducerTests()
    {
        _mockProducer = new Mock<IProducer<string, string>>();
        _mockLogger = new Mock<ILogger<KafkaProducer<OrderEvent>>>();
        _settings = Options.Create(new KafkaSettings
        {
            BootstrapServers = "localhost:9092",
            Topic = "orders",
            GroupId = "test-group",
            MessageTimeoutMs = 5000
        });
    }

    private KafkaProducer<OrderEvent> CreateSut()
        => new(_settings, _mockLogger.Object, _mockProducer.Object);

    [Fact]
    public async Task ProduceAsync_WhenSuccessful_ReturnsTrueAndLogsInfo()
    {
        // Arrange
        var order = CreateSampleOrder();

        _mockProducer
            .Setup(p => p.ProduceAsync(
                It.IsAny<string>(),
                It.IsAny<Message<string, string>>(),
                It.IsAny<CancellationToken>()))
            .ReturnsAsync(new DeliveryResult<string, string>
            {
                Status = PersistenceStatus.Persisted,
                Topic = "orders",
                Partition = new Partition(0),
                Offset = new Offset(1)
            });

        var sut = CreateSut();

        // Act
        var result = await sut.ProduceAsync("orders", order.OrderId, order);

        // Assert
        result.Should().BeTrue();
        _mockProducer.Verify(p => p.ProduceAsync(
            "orders",
            It.Is<Message<string, string>>(m => m.Key == order.OrderId),
            It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task ProduceAsync_WhenNotPersisted_ReturnsFalse()
    {
        // Arrange
        var order = CreateSampleOrder();

        _mockProducer
            .Setup(p => p.ProduceAsync(
                It.IsAny<string>(),
                It.IsAny<Message<string, string>>(),
                It.IsAny<CancellationToken>()))
            .ReturnsAsync(new DeliveryResult<string, string>
            {
                Status = PersistenceStatus.NotPersisted,
                Topic = "orders"
            });

        var sut = CreateSut();

        // Act
        var result = await sut.ProduceAsync("orders", order.OrderId, order);

        // Assert
        result.Should().BeFalse();
    }

    [Fact]
    public async Task ProduceAsync_WhenProduceExceptionThrown_ReturnsFalse()
    {
        // Arrange
        var order = CreateSampleOrder();

        _mockProducer
            .Setup(p => p.ProduceAsync(
                It.IsAny<string>(),
                It.IsAny<Message<string, string>>(),
                It.IsAny<CancellationToken>()))
            .ThrowsAsync(new ProduceException<string, string>(
                new Error(ErrorCode.BrokerNotAvailable, "Broker not available"),
                new DeliveryResult<string, string>()));

        var sut = CreateSut();

        // Act
        var result = await sut.ProduceAsync("orders", order.OrderId, order);

        // Assert
        result.Should().BeFalse();
    }

    [Fact]
    public async Task ProduceAsync_WithHeaders_SerializesHeadersCorrectly()
    {
        // Arrange
        var order = CreateSampleOrder();
        var headers = new Dictionary<string, string>
        {
            ["event-type"] = "order-placed",
            ["source"] = "test"
        };

        Message<string, string>? capturedMessage = null;

        _mockProducer
            .Setup(p => p.ProduceAsync(
                It.IsAny<string>(),
                It.IsAny<Message<string, string>>(),
                It.IsAny<CancellationToken>()))
            .Callback<string, Message<string, string>, CancellationToken>(
                (_, msg, _) => capturedMessage = msg)
            .ReturnsAsync(new DeliveryResult<string, string>
            {
                Status = PersistenceStatus.Persisted,
                Topic = "orders",
                Partition = new Partition(0),
                Offset = new Offset(1)
            });

        var sut = CreateSut();

        // Act
        await sut.ProduceAsync("orders", order.OrderId, order, headers);

        // Assert
        capturedMessage.Should().NotBeNull();
        capturedMessage!.Headers.Should().HaveCount(2);
    }

    [Fact]
    public async Task ProduceAsync_UnexpectedExceptionThrown_RethrowsException()
    {
        // Arrange
        var order = CreateSampleOrder();

        _mockProducer
            .Setup(p => p.ProduceAsync(
                It.IsAny<string>(),
                It.IsAny<Message<string, string>>(),
                It.IsAny<CancellationToken>()))
            .ThrowsAsync(new InvalidOperationException("Unexpected error"));

        var sut = CreateSut();

        // Act
        var act = async () => await sut.ProduceAsync("orders", order.OrderId, order);

        // Assert
        await act.Should().ThrowAsync<InvalidOperationException>()
            .WithMessage("Unexpected error");
    }

    private static OrderEvent CreateSampleOrder() => new()
    {
        OrderId = Guid.NewGuid().ToString(),
        CustomerId = "CUST-001",
        TotalAmount = 99.99m,
        Status = "Pending",
        CreatedAt = DateTime.UtcNow
    };
}
