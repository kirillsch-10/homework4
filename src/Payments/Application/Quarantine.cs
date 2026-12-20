using Contracts;
using Shared;

namespace Payments.Application;

public interface IQuarantineService
{
    Task<bool> Change(Guid messageId, long revision, Guid operationId, string actor, string reason,
        bool replace, CancellationToken ct);
}

internal sealed class QuarantineService(IInboxRepository inbox, IPaymentRepository payments,
    IRecoveryRepository recovery, IUnitOfWork unit) : IQuarantineService
{
    public Task<bool> Change(Guid messageId, long revision, Guid operationId, string actor, string reason,
        bool replace, CancellationToken ct) => unit.Run(async () =>
    {
        var entry = await inbox.Find(messageId, true, ct);
        if (entry is null || entry.State != "QUARANTINED" || entry.Revision != revision || entry.Replaced) return false;
        var message = MessageJson.Read(entry.Payload, MessageTypes.Requests);
        var payment = await payments.Find(message.OrderId, ct);
        if (payment is not null && (replace || payment.UserId != message.UserId || payment.Amount != message.Amount))
            return false;
        var recorded = await recovery.RecordDecision(operationId, message.OrderId, messageId, replace ? "REPLACE" : "RELEASE",
            actor, reason, $"Previous revision={entry.Revision}, attempts={entry.Attempts}, error={entry.LastError}", ct);
        if (!recorded) return false;
        await inbox.Release(messageId, revision, replace, ct);
        return true;
    }, ct);
}
