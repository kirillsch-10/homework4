using Contracts;
using Microsoft.Extensions.Logging;
using Payments.Domain;
using Shared;

namespace Payments.Application;

public interface IInboxRepository
{
    Task<bool> Insert(PaymentMessage message, CancellationToken ct);
    Task<InboxEntry?> Find(Guid messageId, bool lockRow, CancellationToken ct);
    Task<InboxEntry?> Next(CancellationToken ct);
    Task MarkProcessed(Guid id, CancellationToken ct);
    Task Quarantine(Guid id, string reason, CancellationToken ct);
    Task<bool> ScheduleRetry(InboxEntry entry, string reason, CancellationToken ct);
    Task Release(Guid id, long revision, bool replace, CancellationToken ct);
}

public interface IPaymentRepository
{
    Task<bool> Reserve(Payment payment, CancellationToken ct);
    Task<Payment?> Find(Guid orderId, CancellationToken ct);
    Task Complete(Guid id, string? reason, CancellationToken ct);
}

internal sealed class InboxHandler(IInboxRepository inbox, IUnitOfWork unit) : IMessageHandler
{
    public Task<bool> Handle(PaymentMessage message, CancellationToken ct) => unit.Run(async () =>
    {
        if (await inbox.Insert(message, ct)) return true;
        var existing = await inbox.Find(message.MessageId, false, ct)
            ?? throw new InvalidOperationException("Inbox record disappeared.");
        return MessageJson.Read(existing.Payload, MessageTypes.Requests) == message;
    }, ct);
}

public interface IPaymentProcessor
{
    Task<bool> ProcessNext(CancellationToken ct);
}

internal sealed class PaymentProcessor(IInboxRepository inbox, IPaymentRepository payments,
    IAccountRepository accounts, IOutboxWriter outbox, IUnitOfWork unit,
    ILogger<PaymentProcessor> logger) : IPaymentProcessor
{
    public async Task<bool> ProcessNext(CancellationToken ct)
    {
        InboxEntry? entry = null;
        try
        {
            return await unit.Run(async () =>
            {
                entry = await inbox.Next(ct);
                if (entry is null) return false;
                var message = MessageJson.Read(entry.Payload, MessageTypes.Requests);
                var payment = new Payment(Guid.NewGuid(), message.OrderId, message.UserId, message.Amount, "PROCESSING", null);
                if (!await payments.Reserve(payment, ct))
                {
                    var existing = await payments.Find(message.OrderId, ct)
                        ?? throw new InvalidOperationException("Payment disappeared after conflict.");
                    if (existing.UserId != message.UserId || existing.Amount != message.Amount || existing.Status == "PROCESSING")
                    {
                        await inbox.Quarantine(entry.MessageId, "Conflicting payment", ct);
                        logger.LogError("Quarantined {MessageId} for order {OrderId}", entry.MessageId, message.OrderId);
                    }
                    else
                        await inbox.MarkProcessed(entry.MessageId, ct);
                    return true;
                }

                var account = await accounts.Find(message.UserId, true, ct);
                string? reason = account is null ? MessageTypes.Missing
                    : account.Balance < message.Amount ? MessageTypes.Insufficient : null;
                if (reason is null && !await accounts.Debit(message.UserId, message.Amount, ct))
                    throw new InvalidOperationException("Locked account debit failed.");

                await payments.Complete(payment.Id, reason, ct);
                await outbox.Add(message.Result(payment.Id, reason), ct);
                await inbox.MarkProcessed(entry.MessageId, ct);
                return true;
            }, ct);
        }
        catch (StorageUnavailableException)
        {
            throw;
        }
        catch (Exception ex) when (entry is not null && !ct.IsCancellationRequested)
        {
            logger.LogWarning(ex, "Inbox attempt failed for {MessageId}", entry.MessageId);
            var failedEntry = entry;
            var quarantined = await unit.Run(async () =>
            {
                var current = await inbox.Find(failedEntry.MessageId, true, ct);
                if (current is null || current.State != "PENDING" || current.Revision != failedEntry.Revision)
                    return false;
                return await inbox.ScheduleRetry(failedEntry, ex.Message, ct);
            }, ct);
            if (quarantined) logger.LogError("Inbox quarantined: {MessageId}", failedEntry.MessageId);
            return true;
        }
    }
}
