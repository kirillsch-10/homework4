using Payments.Domain;
using Shared;

namespace Payments.Application;

public interface IAccountRepository
{
    Task<Account?> Insert(Guid userId, CancellationToken ct);
    Task<Account?> Find(Guid userId, bool lockRow, CancellationToken ct);
    Task<Account?> Credit(Guid userId, long amount, CancellationToken ct);
    Task<bool> Debit(Guid userId, long amount, CancellationToken ct);
}

public interface IAccountService
{
    Task<Outcome<Account>> Create(Guid userId, CancellationToken ct);
    Task<Outcome<Account>> TopUp(Guid userId, long amount, CancellationToken ct);
    Task<Account?> Balance(Guid userId, CancellationToken ct);
}

internal sealed class AccountService(IAccountRepository accounts, IUnitOfWork unit) : IAccountService
{
    public Task<Outcome<Account>> Create(Guid userId, CancellationToken ct) => unit.Run(async () =>
    {
        var account = await accounts.Insert(userId, ct);
        return account is null ? Outcome<Account>.Fail(Error.Conflict) : Outcome<Account>.Ok(account);
    }, ct);

    public Task<Account?> Balance(Guid userId, CancellationToken ct) =>
        unit.Run(() => accounts.Find(userId, false, ct), ct);

    public Task<Outcome<Account>> TopUp(Guid userId, long amount, CancellationToken ct)
    {
        if (amount <= 0) return Task.FromResult(Outcome<Account>.Fail(Error.Invalid));
        return unit.Run(async () =>
        {
            var account = await accounts.Find(userId, true, ct);
            if (account is null) return Outcome<Account>.Fail(Error.NotFound);
            if (account.Balance > long.MaxValue - amount) return Outcome<Account>.Fail(Error.Invalid);
            var updated = await accounts.Credit(userId, amount, ct)
                ?? throw new InvalidOperationException("Locked account could not be updated.");
            return Outcome<Account>.Ok(updated);
        }, ct);
    }
}
