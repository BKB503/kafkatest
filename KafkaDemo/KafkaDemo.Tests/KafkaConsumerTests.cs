using Confluent.Kafka;
using FluentAssertions;
using KafkaDemo.Models;
using KafkaDemo.Services;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Moq;

namespace KafkaDemo.Tests;

public class KafkaConsumerTests
{
    private readonly Mock<IConsumer<string, string>> _mockConsumer;
    private readonly Mock<ILogger<KafkaConsumer<OrderEvent>>> _mockLogger;
    private readonly IOptions<KafkaSettings> _settings;

    public KafkaConsumerTests()
    {
        _mockConsumer = new Mock<IConsumer<string, string>>();
        _mockLogger = new Mock<ILogger<KafkaConsumer<OrderEvent>>>();
        _settings = Options.Create(new KafkaSettings
        {
            BootstrapServers = "localhost:9092",
            Topic = "orders",
            GroupId = "test-group",
            EnableAutoCommit = false
        });
    }

    private KafkaConsumer<OrderEvent> CreateSut()
        => new(_settings, _mockLogger.Object, _mockConsumer.Object);

    [Fact]
    public async Task ConsumeAsync_WhenMessageReceived_CallsHandlerAndCommits()
    {
        // Arrange
        var order = CreateSampleOrder();
        var json = System.Text.Json.JsonSerializer.Serialize(order);
        OrderEvent? receivedOrder = null;
        var callCount = 0;
        var cts = new CancellationTokenSource();

        _mockConsumer
            .SetupSequence(c => c.Consume(It.IsAny<CancellationToken>()))
            .Returns(CreateConsumeResult(json, order.OrderId))
            .Throws(new OperationCanceledException()); // stops the loop

        var sut = CreateSut();

        // Act
        await sut.ConsumeAsync("orders", async msg =>
        {
            receivedOrder = msg;
            callCount++;
            await Task.CompletedTask;
        }, cts.Token);

        // Assert
        callCount.Should().Be(1);
        receivedOrder.Should().NotBeNull();
        receivedOrder!.OrderId.Should().Be(order.OrderId);
        receivedOrder.CustomerId.Should().Be(order.CustomerId);
        _mockConsumer.Verify(c => c.Commit(It.IsAny<ConsumeResult<string, string>>()), Times.Once);
    }

    [Fact]
    public async Task ConsumeAsync_WhenNullMessage_SkipsHandler()
    {
        // Arrange
        var callCount = 0;

        _mockConsumer
            .SetupSequence(c => c.Consume(It.IsAny<CancellationToken>()))
            .Returns((ConsumeResult<string, string>)null!) // null message
            .Throws(new OperationCanceledException());

        var sut = CreateSut();

        // Act
        await sut.ConsumeAsync("orders", async _ =>
        {
            callCount++;
            await Task.CompletedTask;
        });

        // Assert
        callCount.Should().Be(0);
        _mockConsumer.Verify(c => c.Commit(It.IsAny<ConsumeResult<string, string>>()), Times.Never);
    }

    [Fact]
    public async Task ConsumeAsync_WhenInvalidJson_LogsErrorAndContinues()
    {
        // Arrange
        var callCount = 0;

        _mockConsumer
            .SetupSequence(c => c.Consume(It.IsAny<CancellationToken>()))
            .Returns(CreateConsumeResult("INVALID JSON", "key-1"))
            .Throws(new OperationCanceledException());

        var sut = CreateSut();

        // Act
        await sut.ConsumeAsync("orders", async _ =>
        {
            callCount++;
            await Task.CompletedTask;
        });

        // Assert
        callCount.Should().Be(0);
        _mockConsumer.Verify(c => c.Commit(It.IsAny<ConsumeResult<string, string>>()), Times.Never);
    }

    [Fact]
    public async Task ConsumeAsync_WhenAutoCommitEnabled_DoesNotManuallyCommit()
    {
        // Arrange
        var settingsWithAutoCommit = Options.Create(new KafkaSettings
        {
            BootstrapServers = "localhost:9092",
            Topic = "orders",
            GroupId = "test-group",
            EnableAutoCommit = true
        });

        var order = CreateSampleOrder();
        var json = System.Text.Json.JsonSerializer.Serialize(order);

        _mockConsumer
            .SetupSequence(c => c.Consume(It.IsAny<CancellationToken>()))
            .Returns(CreateConsumeResult(json, order.OrderId))
            .Throws(new OperationCanceledException());

        var sut = new KafkaConsumer<OrderEvent>(settingsWithAutoCommit, _mockLogger.Object, _mockConsumer.Object);

        // Act
        await sut.ConsumeAsync("orders", async _ => await Task.CompletedTask);

        // Assert
        _mockConsumer.Verify(c => c.Commit(It.IsAny<ConsumeResult<string, string>>()), Times.Never);
    }

    [Fact]
    public async Task ConsumeAsync_SubscribesToCorrectTopic()
    {
        // Arrange
        _mockConsumer
            .Setup(c => c.Consume(It.IsAny<CancellationToken>()))
            .Throws(new OperationCanceledException());

        var sut = CreateSut();

        // Act
        await sut.ConsumeAsync("orders", async _ => await Task.CompletedTask);

        // Assert
        _mockConsumer.Verify(c => c.Subscribe("orders"), Times.Once);
    }

    [Fact]
    public async Task ConsumeAsync_WhenCancelled_ClosesConsumer()
    {
        // Arrange
        _mockConsumer
            .Setup(c => c.Consume(It.IsAny<CancellationToken>()))
            .Throws(new OperationCanceledException());

        var sut = CreateSut();

        // Act
        await sut.ConsumeAsync("orders", async _ => await Task.CompletedTask);

        // Assert
        _mockConsumer.Verify(c => c.Close(), Times.Once);
    }

    private static ConsumeResult<string, string> CreateConsumeResult(string value, string key) =>
        new()
        {
            Message = new Message<string, string> { Key = key, Value = value },
            Topic = "orders",
            Partition = new Partition(0),
            Offset = new Offset(1)
        };

    private static OrderEvent CreateSampleOrder() => new()
    {
        OrderId = Guid.NewGuid().ToString(),
        CustomerId = "CUST-001",
        TotalAmount = 149.99m,
        Status = "Pending",
        CreatedAt = DateTime.UtcNow
    };
}
