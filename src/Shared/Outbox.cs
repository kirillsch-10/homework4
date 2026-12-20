using Contracts;
using Dapper;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Shared;

public interface IOutboxWriter
{
    Task Add(PaymentMessage message, CancellationToken ct);
}

public sealed record OutboxEntry(Guid MessageId, Guid LeaseToken, string Payload, long Attempts);

public interface IOutboxRepository
{
    Task<OutboxEntry?> Claim(CancellationToken ct);
    Task<int> Finish(OutboxEntry entry, string? error, CancellationToken ct);
}

internal sealed class OutboxRepository(IDbSession db, IUnitOfWork unit) : IOutboxRepository, IOutboxWriter
{
    public async Task Add(PaymentMessage message, CancellationToken ct)
    {
        var inserted = await db.Connection.ExecuteAsync(db.Command("""
            INSERT INTO outbox(message_id,order_id,type,payload)
            VALUES (@MessageId,@OrderId,@Type,CAST(@Payload AS jsonb))
            """, new { message.MessageId, message.OrderId, message.Type, Payload = MessageJson.Write(message) }, ct));
        if (inserted != 1) throw new InvalidOperationException("Outbox insert did not persist the message.");
    }

    public Task<OutboxEntry?> Claim(CancellationToken ct) => unit.Run(() =>
        db.Connection.QuerySingleOrDefaultAsync<OutboxEntry>(db.Command("""
            WITH ready AS (
                SELECT message_id FROM outbox
                WHERE published_at IS NULL AND next_attempt_at <= now()
                  AND (lease_until IS NULL OR lease_until <= now())
                ORDER BY next_attempt_at,created_at,message_id LIMIT 1 FOR UPDATE SKIP LOCKED
            )
            UPDATE outbox o SET lease_token=@Token,lease_until=now()+interval '30 seconds',attempts=attempts+1
            FROM ready WHERE o.message_id=ready.message_id
            RETURNING o.message_id AS MessageId,o.lease_token AS LeaseToken,o.payload::text AS Payload,o.attempts
            """, new { Token = Guid.NewGuid() }, ct)), ct);

    public Task<int> Finish(OutboxEntry entry, string? error, CancellationToken ct) => unit.Run(() =>
        db.Connection.ExecuteAsync(db.Command("""
            UPDATE outbox SET published_at=CASE WHEN @Success THEN now() ELSE NULL END,
                lease_token=NULL,lease_until=NULL,last_error=@Error,
                next_attempt_at=now()+@Delay * interval '1 second'
            WHERE message_id=@MessageId AND lease_token=@LeaseToken
              AND lease_until>clock_timestamp() AND published_at IS NULL
            """, new { entry.MessageId, entry.LeaseToken, Success = error is null, Error = error,
                Delay = Math.Min(60, 1 << (int)Math.Min(6, entry.Attempts - 1)) }, ct)), ct);
}

public interface IOutboxDispatcher { Task<bool> Dispatch(CancellationToken ct); }

internal sealed class OutboxDispatcher(IOutboxRepository repository, IMessagePublisher publisher,
    QueueSettings queues, ILogger<OutboxDispatcher> logger) : IOutboxDispatcher
{
    public async Task<bool> Dispatch(CancellationToken ct)
    {
        var entry = await repository.Claim(ct);
        if (entry is null) return false;
        string? error = null;
        try
        {
            await publisher.Publish(queues.Outgoing, entry.Payload, ct);
        }
        catch (Exception ex) when (!ct.IsCancellationRequested)
        {
            error = ex.Message;
            logger.LogWarning(ex, "Outbox {MessageId}, attempt {Attempts}", entry.MessageId, entry.Attempts);
            if (entry.Attempts >= 5) logger.LogError("Outbox message requires attention: {MessageId}", entry.MessageId);
        }
        if (await repository.Finish(entry, error, ct) == 0)
            logger.LogWarning("Expired Outbox lease for {MessageId}", entry.MessageId);
        return true;
    }
}

internal sealed class OutboxWorker(IServiceScopeFactory scopes, ILogger<OutboxWorker> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await using var scope = scopes.CreateAsyncScope();
                if (!await scope.ServiceProvider.GetRequiredService<IOutboxDispatcher>().Dispatch(ct))
                    await Task.Delay(200, ct);
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                logger.LogWarning(ex, "Outbox worker will retry");
                await Task.Delay(1000, ct);
            }
            catch (Exception) when (ct.IsCancellationRequested) { return; }
        }
    }
}
