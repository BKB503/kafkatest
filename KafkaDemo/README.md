# Kafka Demo — .NET 8

A production-ready Kafka producer/consumer implementation in .NET 8 with full unit test coverage using xUnit, Moq, and FluentAssertions.

---

## Project Structure

```
KafkaDemo/
├── KafkaDemo/
│   ├── Models/
│   │   ├── KafkaMessage.cs        # Generic message wrapper + OrderEvent
│   │   └── KafkaSettings.cs       # Strongly-typed config
│   ├── Interfaces/
│   │   ├── IKafkaProducer.cs      # Producer abstraction
│   │   └── IKafkaConsumer.cs      # Consumer abstraction
│   ├── Services/
│   │   ├── KafkaProducer.cs       # Confluent producer implementation
│   │   ├── KafkaConsumer.cs       # Confluent consumer implementation
│   │   ├── OrderService.cs        # Business logic using producer
│   │   └── OrderConsumerService.cs# IHostedService background consumer
│   ├── Extensions/
│   │   └── ServiceCollectionExtensions.cs  # DI registration
│   └── appsettings.json
│
└── KafkaDemo.Tests/
    ├── KafkaProducerTests.cs      # 5 unit tests for producer
    ├── KafkaConsumerTests.cs      # 6 unit tests for consumer
    └── OrderServiceTests.cs       # 4 unit tests for OrderService
```

---

## Prerequisites

- [.NET 8 SDK](https://dotnet.microsoft.com/download/dotnet/8.0)
- [Docker](https://www.docker.com/) (for running Kafka locally)

---

## Run Kafka Locally (Docker)

```bash
docker run -d \
  --name kafka \
  -p 9092:9092 \
  -e KAFKA_CFG_NODE_ID=0 \
  -e KAFKA_CFG_PROCESS_ROLES=controller,broker \
  -e KAFKA_CFG_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093 \
  -e KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT \
  -e KAFKA_CFG_CONTROLLER_QUORUM_VOTERS=0@kafka:9093 \
  -e KAFKA_CFG_CONTROLLER_LISTENER_NAMES=CONTROLLER \
  bitnami/kafka:latest
```

Or use Docker Compose:

```yaml
version: "3.9"
services:
  kafka:
    image: bitnami/kafka:latest
    ports:
      - "9092:9092"
    environment:
      - KAFKA_CFG_NODE_ID=0
      - KAFKA_CFG_PROCESS_ROLES=controller,broker
      - KAFKA_CFG_LISTENERS=PLAINTEXT://:9092,CONTROLLER://:9093
      - KAFKA_CFG_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT
      - KAFKA_CFG_CONTROLLER_QUORUM_VOTERS=0@kafka:9093
      - KAFKA_CFG_CONTROLLER_LISTENER_NAMES=CONTROLLER
```

---

## Getting Started

### 1. Restore and build

```bash
dotnet restore
dotnet build
```

### 2. Run the tests

```bash
dotnet test --verbosity normal
```

### 3. Register services in Program.cs

```csharp
using KafkaDemo.Extensions;

var builder = WebApplication.CreateBuilder(args);

// Bind Kafka settings from appsettings.json
builder.Services.Configure<KafkaSettings>(
    builder.Configuration.GetSection(KafkaSettings.SectionName));

// Register all Kafka services + hosted consumer
builder.Services.AddKafka();

var app = builder.Build();
app.Run();
```

### 4. Produce a message

```csharp
public class MyController : ControllerBase
{
    private readonly OrderService _orderService;

    public MyController(OrderService orderService)
        => _orderService = orderService;

    [HttpPost("orders")]
    public async Task<IActionResult> CreateOrder([FromBody] OrderEvent order)
    {
        var success = await _orderService.PlaceOrderAsync(order);
        return success ? Ok() : StatusCode(500);
    }
}
```

---

## Configuration (appsettings.json)

```json
{
  "Kafka": {
    "BootstrapServers": "localhost:9092",
    "GroupId": "kafka-demo-group",
    "Topic": "orders",
    "MessageTimeoutMs": 5000,
    "AutoOffsetReset": "earliest",
    "EnableAutoCommit": false
  }
}
```

---

## Unit Tests Overview

| Test Class              | Tests | What's Covered |
|-------------------------|-------|----------------|
| `KafkaProducerTests`    | 5     | Success, not persisted, ProduceException, headers, rethrow |
| `KafkaConsumerTests`    | 6     | Message handling, null skip, invalid JSON, auto-commit, subscribe, close |
| `OrderServiceTests`     | 4     | Success, failure, correct topic, required headers |

### Key Testing Patterns

- **Interface injection** — `IProducer<K,V>` and `IConsumer<K,V>` are injected via constructor overloads, making them mockable with Moq
- **FluentAssertions** — for readable, expressive assertions
- **Callback verification** — captures arguments passed to mocked methods to assert on headers, keys, etc.
- **OperationCanceledException** — used to gracefully break the consumer loop in tests

---

## NuGet Packages

| Package | Version | Purpose |
|---------|---------|---------|
| `Confluent.Kafka` | 2.4.0 | Kafka client |
| `Microsoft.Extensions.Logging.Abstractions` | 8.0.0 | ILogger |
| `Microsoft.Extensions.Options` | 8.0.0 | IOptions config |
| `System.Text.Json` | 8.0.4 | JSON serialisation |
| `xunit` | 2.7.0 | Test framework |
| `Moq` | 4.20.70 | Mocking |
| `FluentAssertions` | 6.12.0 | Assertions |
| `coverlet.collector` | 6.0.1 | Code coverage |
