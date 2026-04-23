using FluentAssertions;
using KafkaDemo.Interfaces;
using KafkaDemo.Models;
using KafkaDemo.Services;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Moq;

namespace KafkaDemo.Tests;

public class OrderServiceTests
{
    private readonly Mock<IKafkaProducer<OrderEvent>> _mockProducer;
    private readonly Mock<ILogger<OrderService>> _mockLogger;
    private readonly IOptions<KafkaSettings> _settings;

    public OrderServiceTests()
    {
        _mockProducer = new Mock<IKafkaProducer<OrderEvent>>();
        _mockLogger = new Mock<ILogger<OrderService>>();
        _settings = Options.Create(new KafkaSettings
        {
            Topic = "orders",
            BootstrapServers = "localhost:9092"
        });
    }

    private OrderService CreateSut() =>
        new(_mockProducer.Object, _settings, _mockLogger.Object);

    [Fact]
    public async Task PlaceOrderAsync_WhenProducerSucceeds_ReturnsTrue()
    {
        // Arrange
        var order = CreateSampleOrder();

        _mockProducer
            .Setup(p => p.ProduceAsync(
                It.IsAny<string>(),
                It.IsAny<string>(),
                It.IsAny<OrderEvent>(),
                It.IsAny<Dictionary<string, string>>(),
                It.IsAny<CancellationToken>()))
            .ReturnsAsync(true);

        var sut = CreateSut();

        // Act
        var result = await sut.PlaceOrderAsync(order);

        // Assert
        result.Should().BeTrue();
    }

    [Fact]
    public async Task PlaceOrderAsync_WhenProducerFails_ReturnsFalse()
    {
        // Arrange
        var order = CreateSampleOrder();

        _mockProducer
            .Setup(p => p.ProduceAsync(
                It.IsAny<string>(),
                It.IsAny<string>(),
                It.IsAny<OrderEvent>(),
                It.IsAny<Dictionary<string, string>>(),
                It.IsAny<CancellationToken>()))
            .ReturnsAsync(false);

        var sut = CreateSut();

        // Act
        var result = await sut.PlaceOrderAsync(order);

        // Assert
        result.Should().BeFalse();
    }

    [Fact]
    public async Task PlaceOrderAsync_PublishesToCorrectTopic()
    {
        // Arrange
        var order = CreateSampleOrder();

        _mockProducer
            .Setup(p => p.ProduceAsync(
                It.IsAny<string>(),
                It.IsAny<string>(),
                It.IsAny<OrderEvent>(),
                It.IsAny<Dictionary<string, string>>(),
                It.IsAny<CancellationToken>()))
            .ReturnsAsync(true);

        var sut = CreateSut();

        // Act
        await sut.PlaceOrderAsync(order);

        // Assert
        _mockProducer.Verify(p => p.ProduceAsync(
            "orders",
            order.OrderId,
            order,
            It.IsAny<Dictionary<string, string>>(),
            It.IsAny<CancellationToken>()), Times.Once);
    }

    [Fact]
    public async Task PlaceOrderAsync_IncludesRequiredHeaders()
    {
        // Arrange
        var order = CreateSampleOrder();
        Dictionary<string, string>? capturedHeaders = null;

        _mockProducer
            .Setup(p => p.ProduceAsync(
                It.IsAny<string>(),
                It.IsAny<string>(),
                It.IsAny<OrderEvent>(),
                It.IsAny<Dictionary<string, string>>(),
                It.IsAny<CancellationToken>()))
            .Callback<string, string, OrderEvent, Dictionary<string, string>, CancellationToken>(
                (_, _, _, headers, _) => capturedHeaders = headers)
            .ReturnsAsync(true);

        var sut = CreateSut();

        // Act
        await sut.PlaceOrderAsync(order);

        // Assert
        capturedHeaders.Should().NotBeNull();
        capturedHeaders!.Should().ContainKey("event-type").WhoseValue.Should().Be("order-placed");
        capturedHeaders.Should().ContainKey("source").WhoseValue.Should().Be("order-service");
        capturedHeaders.Should().ContainKey("correlation-id");
    }

    private static OrderEvent CreateSampleOrder() => new()
    {
        OrderId = Guid.NewGuid().ToString(),
        CustomerId = "CUST-001",
        TotalAmount = 250.00m,
        Status = "Pending",
        CreatedAt = DateTime.UtcNow
    };
}
