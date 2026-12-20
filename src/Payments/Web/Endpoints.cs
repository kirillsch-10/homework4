using Payments.Application;
using Shared;

namespace Payments.Web;

public sealed record TopUp(long Amount);

public static class Endpoints
{
    public static void MapAccounts(this WebApplication app)
    {
        var routes = app.MapGroup("/accounts");
        routes.MapPost("", async (HttpContext context, IAccountService service, CancellationToken ct) =>
        {
            if (!RequestUser.TryGet(context, out var user)) return Results.BadRequest("Valid X-User-Id is required.");
            var result = await service.Create(user, ct);
            return result.Error == Error.Conflict ? Results.Conflict("Account already exists.")
                : Results.Created("/accounts/balance", result.Value);
        });
        routes.MapPost("/top-ups", async (HttpContext context, TopUp request, IAccountService service, CancellationToken ct) =>
        {
            if (!RequestUser.TryGet(context, out var user)) return Results.BadRequest("Valid X-User-Id is required.");
            var result = await service.TopUp(user, request.Amount, ct);
            return result.Error switch
            {
                Error.NotFound => Results.NotFound(),
                Error.Invalid => Results.UnprocessableEntity("Invalid amount or balance limit exceeded."),
                _ => Results.Ok(result.Value)
            };
        });
        routes.MapGet("/balance", async (HttpContext context, IAccountService service, CancellationToken ct) =>
        {
            if (!RequestUser.TryGet(context, out var user)) return Results.BadRequest("Valid X-User-Id is required.");
            var account = await service.Balance(user, ct);
            return account is null ? Results.NotFound() : Results.Ok(account);
        });
    }
}
