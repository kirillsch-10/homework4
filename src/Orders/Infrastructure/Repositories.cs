using Contracts;
using Dapper;
using Npgsql;
using Orders.Application;
using Orders.Domain;
using Shared;

namespace Orders.Infrastructure;

internal sealed class OrderRepository(IDbSession db) : IOrderRepository
{
    private const string Columns = """id, user_id AS UserId, amount, description, status, created_at AS CreatedAt, payment_id AS PaymentId, failure_reason AS FailureReason""";
    public async Task Add(Order order, CancellationToken ct)
    {
        var inserted = await db.Connection.ExecuteAsync(db.Command("""
            INSERT INTO orders(id,user_id,amount,description,status,created_at)
            VALUES (@Id,@UserId,@Amount,@Description,@Status,@CreatedAt)
            """, order, ct));
        if (inserted != 1) throw new InvalidOperationException("Order was not saved.");
    }

    public Task<Order?> Find(Guid userId, Guid orderId, CancellationToken ct) =>
        db.Connection.QuerySingleOrDefaultAsync<Order>(db.Command(
            $"SELECT {Columns} FROM orders WHERE id=@orderId AND user_id=@userId", new { userId, orderId }, ct));

    public async Task<IReadOnlyList<Order>> List(Guid userId, CancellationToken ct) =>
        (await db.Connection.QueryAsync<Order>(db.Command(
            $"SELECT {Columns} FROM orders WHERE user_id=@userId ORDER BY created_at DESC,id", new { userId }, ct))).AsList();

    public async Task<ResultWrite> ApplyResult(PaymentResult message, CancellationToken ct)
    {
        try
        {
            return await db.Connection.ExecuteAsync(db.Command("""
                UPDATE orders SET status=@Status,payment_id=@PaymentId,result_message_id=@MessageId,failure_reason=@Reason
                WHERE id=@OrderId AND user_id=@UserId AND amount=@Amount AND status='NEW'
                """, new { message.OrderId, message.UserId, message.Amount, message.PaymentId, message.MessageId,
                    message.Reason, message.Status }, ct)) == 1 ? ResultWrite.Updated : ResultWrite.Unchanged;
        }
        catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.UniqueViolation)
        {
            return ResultWrite.Conflict;
        }
    }
}

internal sealed class ResultReceiptRepository(IDbSession db) : IResultReceiptRepository
{
    public async Task<bool> Insert(PaymentMessage message, CancellationToken ct) =>
        await db.Connection.ExecuteAsync(db.Command("""
            INSERT INTO result_receipts(message_id,order_id,payload)
            VALUES (@MessageId,@OrderId,CAST(@Payload AS jsonb)) ON CONFLICT(message_id) DO NOTHING
            """, new { message.MessageId, message.OrderId, Payload = MessageJson.Write(message) }, ct)) == 1;

    public async Task<PaymentMessage?> Find(Guid messageId, CancellationToken ct)
    {
        var json = await db.Connection.QuerySingleOrDefaultAsync<string>(db.Command(
            "SELECT payload::text FROM result_receipts WHERE message_id=@messageId", new { messageId }, ct));
        return json is null ? null : MessageJson.Read(json, MessageTypes.Results);
    }
}
