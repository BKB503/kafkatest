using KafkaDemo.Interfaces;
using KafkaDemo.Models;
using KafkaDemo.Services;
using Microsoft.Extensions.DependencyInjection;

namespace KafkaDemo.Extensions;

public static class ServiceCollectionExtensions
{
    public static IServiceCollection AddKafka(this IServiceCollection services)
    {
        services.AddSingleton<IKafkaProducer<OrderEvent>, KafkaProducer<OrderEvent>>();
        services.AddSingleton<IKafkaConsumer<OrderEvent>, KafkaConsumer<OrderEvent>>();
        services.AddScoped<OrderService>();
        services.AddHostedService<OrderConsumerService>();
        return services;
    }
}
