using System.Text;
using Contracts;
using Orders.Domain;
using Shared;

namespace Orders.Application;

public interface IOrderRepository
{
    Task Add(Order order, CancellationToken ct);
    Task<Order?> Find(Guid userId, Guid orderId, CancellationToken ct);
    Task<IReadOnlyList<Order>> List(Guid userId, CancellationToken ct);
    Task<ResultWrite> ApplyResult(PaymentResult result, CancellationToken ct);
}

public interface IResultReceiptRepository
{
    Task<bool> Insert(PaymentMessage message, CancellationToken ct);
    Task<PaymentMessage?> Find(Guid messageId, CancellationToken ct);
}

public interface IOrderService
{
    Task<Outcome<Order>> Create(Guid userId, long amount, string? description, CancellationToken ct);
    Task<Order?> Find(Guid userId, Guid id, CancellationToken ct);
    Task<IReadOnlyList<Order>> List(Guid userId, CancellationToken ct);
}

internal sealed class OrderService(IOrderRepository orders, IOutboxWriter outbox, IUnitOfWork unit) : IOrderService
{
    public Task<Outcome<Order>> Create(Guid userId, long amount, string? description, CancellationToken ct)
    {
        description = description?.Trim();
        if (amount <= 0 || string.IsNullOrEmpty(description) || description.Contains('\0') ||
            description.EnumerateRunes().Count() > 500)
            return Task.FromResult(Outcome<Order>.Fail(Error.Invalid));

        var order = Order.Create(userId, amount, description);
        return unit.Run(async () =>
        {
            await orders.Add(order, ct);
            await outbox.Add(PaymentMessage.Request(order.Id, order.UserId, order.Amount), ct);
            return Outcome<Order>.Ok(order);
        }, ct);
    }

    public Task<Order?> Find(Guid userId, Guid id, CancellationToken ct) =>
        unit.Run(() => orders.Find(userId, id, ct), ct);

    public Task<IReadOnlyList<Order>> List(Guid userId, CancellationToken ct) =>
        unit.Run(() => orders.List(userId, ct), ct);
}

public enum ResultWrite { Updated, Unchanged, Conflict }

internal sealed class ResultHandler(IOrderRepository orders, IResultReceiptRepository receipts, IUnitOfWork unit)
    : IMessageHandler
{
    public Task<bool> Handle(PaymentMessage message, CancellationToken ct) =>
        unit.Run(async () =>
        {
            if (!await receipts.Insert(message, ct))
            {
                var existing = await receipts.Find(message.MessageId, ct)
                    ?? throw new InvalidOperationException("Receipt disappeared.");
                return existing == message;
            }

            var result = new PaymentResult(message.OrderId, message.UserId, message.Amount,
                message.PaymentId!.Value, message.MessageId, message.Reason);
            var write = await orders.ApplyResult(result, ct);
            if (write == ResultWrite.Updated) return true;
            if (write == ResultWrite.Conflict) return false;
            var order = await orders.Find(message.UserId, message.OrderId, ct);
            return order?.Matches(result) == true;
        }, ct, commit: accepted => accepted);
}
