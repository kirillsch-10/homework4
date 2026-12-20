using Shared;
using Payments.Application;

namespace Payments.Infrastructure;

public static class QuarantineCommand
{
    public static async Task<bool> TryRun(IServiceProvider services, string[] args)
    {
        if (args.FirstOrDefault() is not ("release" or "replace")) return false;
        if (args.Length != 6 || !Guid.TryParse(args[1], out var messageId) ||
            !long.TryParse(args[2], out var revision) || !Guid.TryParse(args[3], out var operationId) ||
            messageId == Guid.Empty || operationId == Guid.Empty || revision < 0 ||
            string.IsNullOrWhiteSpace(args[4]) || string.IsNullOrWhiteSpace(args[5]))
            return RecoveryCommand.Fail("Usage: release|replace MESSAGE_ID REVISION OPERATION_ID OPERATOR REASON");
        await using var scope = services.CreateAsyncScope();
        if (!await scope.ServiceProvider.GetRequiredService<IQuarantineService>().Change(messageId, revision,
            operationId, args[4], args[5], args[0] == "replace", CancellationToken.None))
            return RecoveryCommand.Fail("Invalid entry, stale revision, reused operation ID or conflicting payment.");
        Console.WriteLine("Quarantine decision recorded.");
        return true;
    }
}
