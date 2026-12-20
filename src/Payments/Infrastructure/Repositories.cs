using Contracts;
using Dapper;
using Payments.Application;
using Payments.Domain;
using Shared;

namespace Payments.Infrastructure;

internal sealed class AccountRepository(IDbSession db) : IAccountRepository
{
    public Task<Account?> Insert(Guid userId, CancellationToken ct) =>
        db.Connection.QuerySingleOrDefaultAsync<Account>(db.Command("""
            INSERT INTO accounts(id,user_id) VALUES (@Id,@userId)
            ON CONFLICT(user_id) DO NOTHING RETURNING id,user_id AS UserId,balance
            """, new { Id = Guid.NewGuid(), userId }, ct));

    public Task<Account?> Find(Guid userId, bool lockRow, CancellationToken ct) =>
        db.Connection.QuerySingleOrDefaultAsync<Account>(db.Command(
            "SELECT id,user_id AS UserId,balance FROM accounts WHERE user_id=@userId" + (lockRow ? " FOR UPDATE" : ""),
            new { userId }, ct));

    public Task<Account?> Credit(Guid userId, long amount, CancellationToken ct) =>
        db.Connection.QuerySingleOrDefaultAsync<Account>(db.Command("""
            UPDATE accounts SET balance=balance+@amount WHERE user_id=@userId AND balance<=@maxBefore
            RETURNING id,user_id AS UserId,balance
            """, new { userId, amount, maxBefore = long.MaxValue - amount }, ct));

    public async Task<bool> Debit(Guid userId, long amount, CancellationToken ct) =>
        await db.Connection.ExecuteAsync(db.Command("""
            UPDATE accounts SET balance=balance-@amount WHERE user_id=@userId AND balance>=@amount
            """, new { userId, amount }, ct)) == 1;
}

internal sealed class PaymentRepository(IDbSession db) : IPaymentRepository
{
    public async Task<bool> Reserve(Payment payment, CancellationToken ct) =>
        await db.Connection.ExecuteAsync(db.Command("""
            INSERT INTO payments(id,order_id,user_id,amount,status)
            VALUES (@Id,@OrderId,@UserId,@Amount,@Status) ON CONFLICT(order_id) DO NOTHING
            """, payment, ct)) == 1;

    public Task<Payment?> Find(Guid orderId, CancellationToken ct) =>
        db.Connection.QuerySingleOrDefaultAsync<Payment>(db.Command("""
            SELECT id,order_id AS OrderId,user_id AS UserId,amount,status,failure_reason AS FailureReason
            FROM payments WHERE order_id=@orderId
            """, new { orderId }, ct));

    public async Task Complete(Guid id, string? reason, CancellationToken ct)
    {
        var changed = await db.Connection.ExecuteAsync(db.Command("""
            UPDATE payments SET status=@status,failure_reason=@reason WHERE id=@id AND status='PROCESSING'
            """, new { id, reason, status = reason is null ? "SUCCESS" : "FAILED" }, ct));
        if (changed != 1) throw new InvalidOperationException("Payment not reserved.");
    }
}

internal sealed class InboxRepository(IDbSession db) : IInboxRepository
{
    private const string Columns = "message_id AS MessageId,payload::text AS Payload,state,attempts,revision,replaced,last_error AS LastError";

    public async Task<bool> Insert(PaymentMessage message, CancellationToken ct) =>
        await db.Connection.ExecuteAsync(db.Command("""
            INSERT INTO inbox(message_id,order_id,payload) VALUES (@MessageId,@OrderId,CAST(@Payload AS jsonb))
            ON CONFLICT(message_id) DO NOTHING
            """, new { message.MessageId, message.OrderId, Payload = MessageJson.Write(message) }, ct)) == 1;

    public Task<InboxEntry?> Find(Guid messageId, bool lockRow, CancellationToken ct) =>
        db.Connection.QuerySingleOrDefaultAsync<InboxEntry>(db.Command(
            $"SELECT {Columns} FROM inbox WHERE message_id=@messageId" + (lockRow ? " FOR UPDATE" : ""),
            new { messageId }, ct));

    public Task<InboxEntry?> Next(CancellationToken ct) =>
        db.Connection.QuerySingleOrDefaultAsync<InboxEntry>(db.Command($"""
            SELECT {Columns} FROM inbox WHERE state='PENDING' AND next_attempt_at<=now()
            ORDER BY next_attempt_at,received_at,message_id LIMIT 1 FOR UPDATE SKIP LOCKED
            """, null, ct));

    public Task MarkProcessed(Guid id, CancellationToken ct) => Finish(id, null, ct);

    public Task Quarantine(Guid id, string reason, CancellationToken ct) => Finish(id, reason, ct);

    private async Task Finish(Guid id, string? reason, CancellationToken ct)
    {
        var changed = await db.Connection.ExecuteAsync(db.Command("""
            UPDATE inbox SET state=@state,revision=revision+1,last_error=@reason,
                processed_at=CASE WHEN @processed THEN now() ELSE NULL END
            WHERE message_id=@id AND state='PENDING'
            """, new { id, reason, processed = reason is null,
                state = reason is null ? "PROCESSED" : "QUARANTINED" }, ct));
        if (changed != 1) throw new InvalidOperationException("Inbox record was not pending.");
    }

    public async Task<bool> ScheduleRetry(InboxEntry entry, string reason, CancellationToken ct)
    {
        var quarantine = entry.Attempts + 1 >= 5;
        var changed = await db.Connection.ExecuteAsync(db.Command("""
            UPDATE inbox SET attempts=attempts+1,revision=revision+1,last_error=@reason,state=@state,
                next_attempt_at=now()+@delay * interval '1 second'
            WHERE message_id=@MessageId AND state='PENDING' AND revision=@Revision
            """, new { entry.MessageId, entry.Revision, reason,
                state = quarantine ? "QUARANTINED" : "PENDING", delay = 1 << Math.Min(4, entry.Attempts) }, ct));
        return changed == 1 && quarantine;
    }

    public async Task Release(Guid id, long revision, bool replace, CancellationToken ct)
    {
        var changed = await db.Connection.ExecuteAsync(db.Command("""
            UPDATE inbox SET state=@state,replaced=@replace,revision=revision+1,
                attempts=CASE WHEN @replace THEN attempts ELSE 0 END,
                last_error=CASE WHEN @replace THEN last_error ELSE NULL END,next_attempt_at=now()
            WHERE message_id=@id AND revision=@revision AND state='QUARANTINED' AND NOT replaced
            """, new { id, revision, replace, state = replace ? "QUARANTINED" : "PENDING" }, ct));
        if (changed != 1) throw new InvalidOperationException("Quarantine entry has changed.");
    }
}
