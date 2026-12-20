using Contracts;
using Dapper;
using Microsoft.Extensions.DependencyInjection;

namespace Shared;

public sealed record RecoveryEntry(Guid OperationId, Guid OrderId, string State, string Payload);
public sealed record RecoverySource(Guid MessageId, string Payload);

public interface IRecoveryRepository
{
    Task<RecoverySource?> Source(Guid orderId, CancellationToken ct);
    Task<RecoveryEntry?> Find(Guid operationId, CancellationToken ct);
    Task<bool> AddReplay(Guid operationId, Guid orderId, Guid source, string payload,
        string actor, string reason, CancellationToken ct);
    Task MarkSent(Guid operationId, CancellationToken ct);
    Task<bool> RecordDecision(Guid operationId, Guid orderId, Guid source, string action,
        string actor, string reason, string details, CancellationToken ct);
}

internal sealed class RecoveryRepository(IDbSession db) : IRecoveryRepository
{
    public Task<RecoverySource?> Source(Guid orderId, CancellationToken ct) =>
        db.Connection.QuerySingleOrDefaultAsync<RecoverySource>(db.Command("""
            SELECT message_id AS MessageId,payload::text AS Payload FROM outbox WHERE order_id=@orderId AND published_at IS NOT NULL
            """, new { orderId }, ct));

    public Task<RecoveryEntry?> Find(Guid operationId, CancellationToken ct) =>
        db.Connection.QuerySingleOrDefaultAsync<RecoveryEntry>(db.Command("""
            SELECT operation_id AS OperationId,order_id AS OrderId,state,replay_payload::text AS Payload
            FROM recovery_log WHERE operation_id=@operationId AND action='REPLAY'
            """, new { operationId }, ct));

    public async Task<bool> AddReplay(Guid operationId, Guid orderId, Guid source, string payload,
        string actor, string reason, CancellationToken ct) =>
        await db.Connection.ExecuteAsync(db.Command("""
            INSERT INTO recovery_log(operation_id,order_id,source_message_id,action,operator_id,reason,state,replay_payload)
            VALUES (@operationId,@orderId,@source,'REPLAY',@actor,@reason,'READY',CAST(@payload AS jsonb))
            ON CONFLICT(operation_id) DO NOTHING
            """, new { operationId, orderId, source, payload, actor, reason }, ct)) == 1;

    public Task MarkSent(Guid operationId, CancellationToken ct) => db.Connection.ExecuteAsync(db.Command("""
        UPDATE recovery_log SET state='SENT',completed_at=now() WHERE operation_id=@operationId AND state='READY'
        """, new { operationId }, ct));

    public async Task<bool> RecordDecision(Guid operationId, Guid orderId, Guid source, string action,
        string actor, string reason, string details, CancellationToken ct) =>
        await db.Connection.ExecuteAsync(db.Command("""
            INSERT INTO recovery_log(operation_id,order_id,source_message_id,action,operator_id,reason,state,details,completed_at)
            VALUES (@operationId,@orderId,@source,@action,@actor,@reason,'DONE',@details,now())
            ON CONFLICT(operation_id) DO NOTHING
            """, new { operationId, orderId, source, action, actor, reason, details }, ct)) == 1;
}

public interface IRecoveryService
{
    Task<bool> Replay(Guid orderId, Guid operationId, string actor, string reason, bool newMessageId, CancellationToken ct);
}

internal sealed class RecoveryService(IRecoveryRepository repository, IUnitOfWork unit,
    IMessagePublisher publisher, QueueSettings queues) : IRecoveryService
{
    public async Task<bool> Replay(Guid orderId, Guid operationId, string actor, string reason, bool newMessageId, CancellationToken ct)
    {
        var job = await unit.Run(async () =>
        {
            var existing = await repository.Find(operationId, ct);
            if (existing is not null) return existing.OrderId == orderId ? existing : null;
            var source = await repository.Source(orderId, ct);
            if (source is null) return null;
            var message = MessageJson.Read(source.Payload, queues.Outgoing);
            if (newMessageId) message = message with { MessageId = Guid.NewGuid() };
            await repository.AddReplay(operationId, orderId, source.MessageId, MessageJson.Write(message), actor, reason, ct);
            existing = await repository.Find(operationId, ct);
            return existing?.OrderId == orderId ? existing : null;
        }, ct);
        if (job is null) return false;
        if (job.State == "SENT") return true;
        await publisher.Publish(queues.Outgoing, job.Payload, ct);
        await unit.Run(async () =>
        {
            await repository.MarkSent(operationId, ct);
            return true;
        }, ct);
        return true;
    }
}

public static class RecoveryCommand
{
    public static IServiceCollection AddRecovery(this IServiceCollection services)
    {
        services.AddScoped<IRecoveryRepository, RecoveryRepository>();
        services.AddScoped<IRecoveryService, RecoveryService>();
        return services;
    }

    public static bool Fail(string message)
    {
        Console.Error.WriteLine(message);
        Environment.ExitCode = 1;
        return true;
    }

    public static async Task<bool> TryRun(IServiceProvider services, string[] args)
    {
        if (args.FirstOrDefault() != "replay") return false;
        if (args.Length is < 5 or > 6 || !Guid.TryParse(args[1], out var orderId) ||
            !Guid.TryParse(args[2], out var operationId) || orderId == Guid.Empty || operationId == Guid.Empty || string.IsNullOrWhiteSpace(args[3]) ||
            string.IsNullOrWhiteSpace(args[4]) || args.Length == 6 && args[5] != "new-id")
            return Fail("Usage: replay ORDER_ID OPERATION_ID OPERATOR REASON [new-id]");
        await using var scope = services.CreateAsyncScope();
        try
        {
            var recovery = scope.ServiceProvider.GetRequiredService<IRecoveryService>();
            if (!await recovery.Replay(orderId, operationId, args[3], args[4], args.Length == 6, CancellationToken.None))
                return Fail("No confirmed Outbox entry or operation ID already used for a different action.");
        }
        catch (Exception ex) when (ex is RabbitMQ.Client.Exceptions.PublishException
            or RabbitMQ.Client.Exceptions.BrokerUnreachableException or OperationCanceledException
            or StorageUnavailableException)
        {
            return Fail($"Replay not confirmed ({ex.Message}). Retry with operation ID {operationId}.");
        }
        Console.WriteLine("Replay confirmed (or previously confirmed). Check the order before removing any DLQ entry.");
        return true;
    }
}
