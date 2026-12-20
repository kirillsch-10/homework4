using System.Text;
using System.Text.Json;
using Contracts;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Shared;

public sealed record QueueSettings(string Incoming, string Outgoing);

public interface IMessagePublisher
{
    Task Publish(string queue, string json, CancellationToken ct);
}

public interface IMessageHandler
{
    Task<bool> Handle(PaymentMessage message, CancellationToken ct);
}

internal interface IRabbitConnection
{
    Task<IConnection> Open(CancellationToken ct);
}

internal sealed class RabbitConnection(IConfiguration configuration) : IRabbitConnection
{
    public Task<IConnection> Open(CancellationToken ct) => new ConnectionFactory
    {
        Uri = new Uri(configuration["Rabbit:Uri"] ?? throw new InvalidOperationException("Rabbit:Uri is required.")),
        AutomaticRecoveryEnabled = false,
        RequestedHeartbeat = TimeSpan.FromSeconds(15),
        RequestedConnectionTimeout = TimeSpan.FromSeconds(5)
    }.CreateConnectionAsync(ct);
}

internal sealed class RabbitPublisher(IRabbitConnection factory, ILogger<RabbitPublisher> logger) : IMessagePublisher, IAsyncDisposable
{
    private readonly SemaphoreSlim gate = new(1);
    private IConnection? connection;
    private IChannel? channel;

    public async Task Publish(string queue, string json, CancellationToken ct)
    {
        await gate.WaitAsync(ct);
        try
        {
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(ct);
            timeout.CancelAfter(TimeSpan.FromSeconds(10));
            var token = timeout.Token;
            if (channel is null || !channel.IsOpen)
            {
                await Reset();
                connection = await factory.Open(token);
                channel = await connection.CreateChannelAsync(new CreateChannelOptions(true, true), token);
            }
            var message = MessageJson.Read(json, queue);
            var props = new BasicProperties
            {
                Persistent = true, ContentType = "application/json",
                MessageId = message.MessageId.ToString(), CorrelationId = message.CorrelationId.ToString(),
                Type = message.Type
            };
            await channel.BasicPublishAsync("", queue, mandatory: true, props, Encoding.UTF8.GetBytes(json), token);
            logger.LogInformation("Confirmed {Type} {MessageId} order {OrderId} correlation {CorrelationId}",
                message.Type, message.MessageId, message.OrderId, message.CorrelationId);
        }
        catch
        {
            await Reset();
            throw;
        }
        finally { gate.Release(); }
    }

    private async Task Reset()
    {
        try { if (channel != null) await channel.DisposeAsync(); }
        catch (Exception ex) { logger.LogDebug(ex, "Channel already closed"); }
        try { if (connection != null) await connection.DisposeAsync(); }
        catch (Exception ex) { logger.LogDebug(ex, "Connection already closed"); }
        channel = null;
        connection = null;
    }

    public async ValueTask DisposeAsync()
    {
        await Reset();
        gate.Dispose();
    }
}

internal sealed class RabbitConsumer(IRabbitConnection factory, QueueSettings queues,
    IServiceScopeFactory scopes, ILogger<RabbitConsumer> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        int delay = 1;
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await using var conn = await factory.Open(ct);
                await using var channel = await conn.CreateChannelAsync(cancellationToken: ct);
                await channel.BasicQosAsync(0, 1, false, ct);
                var stopped = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                channel.ChannelShutdownAsync += (_, _) => { stopped.TrySetResult(); return Task.CompletedTask; };
                var consumer = new AsyncEventingBasicConsumer(channel);
                consumer.UnregisteredAsync += (_, _) => { stopped.TrySetResult(); return Task.CompletedTask; };
                consumer.ReceivedAsync += async (_, args) =>
                {
                    try
                    {
                        PaymentMessage message;
                        try
                        {
                            message = MessageJson.Read(new UTF8Encoding(false, true).GetString(args.Body.Span), queues.Incoming);
                        }
                        catch (Exception ex) when (ex is JsonException or DecoderFallbackException or InvalidOperationException)
                        {
                            logger.LogWarning(ex, "Invalid message in {Queue}, rejected to DLQ", queues.Incoming);
                            await channel.BasicRejectAsync(args.DeliveryTag, false, ct);
                            return;
                        }

                        await using var scope = scopes.CreateAsyncScope();
                        var accepted = await scope.ServiceProvider.GetRequiredService<IMessageHandler>().Handle(message, ct);
                        if (accepted)
                        {
                            await channel.BasicAckAsync(args.DeliveryTag, false, ct);
                            logger.LogInformation("Accepted {Type} {MessageId} order {OrderId}", message.Type, message.MessageId, message.OrderId);
                        }
                        else
                        {
                            logger.LogError("Conflicting message {MessageId}, order {OrderId}", message.MessageId, message.OrderId);
                            await channel.BasicRejectAsync(args.DeliveryTag, false, ct);
                        }
                        delay = 1;
                    }
                    catch (Exception ex)
                    {
                        logger.LogWarning(ex, "Consumer failed. Unacknowledged messages will be redelivered.");
                        stopped.TrySetException(ex);
                    }
                };
                await channel.BasicConsumeAsync(queues.Incoming, false, consumer, cancellationToken: ct);
                logger.LogInformation("Consuming {Queue}", queues.Incoming);
                await stopped.Task.WaitAsync(ct);
                await Task.Delay(TimeSpan.FromSeconds(delay), ct);
                delay = Math.Min(delay * 2, 60);
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                logger.LogWarning(ex, "Consumer reconnect in {Delay}s", delay);
                await Task.Delay(TimeSpan.FromSeconds(delay), ct);
                delay = Math.Min(delay * 2, 60);
            }
            catch (Exception) when (ct.IsCancellationRequested) { return; }
        }
    }
}

public static class MessagingRegistration
{
    public static IServiceCollection AddMessaging(this IServiceCollection services, string incoming, string outgoing)
    {
        services.AddSingleton(new QueueSettings(incoming, outgoing));
        services.AddSingleton<IRabbitConnection, RabbitConnection>();
        services.AddSingleton<IMessagePublisher, RabbitPublisher>();
        services.AddScoped<IOutboxRepository, OutboxRepository>();
        services.AddScoped<IOutboxWriter, OutboxRepository>();
        services.AddScoped<IOutboxDispatcher, OutboxDispatcher>();
        services.AddHostedService<OutboxWorker>();
        services.AddHostedService<RabbitConsumer>();
        return services;
    }
}
