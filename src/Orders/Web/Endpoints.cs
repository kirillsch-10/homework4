using Orders.Application;
using Shared;

namespace Orders.Web;

public sealed record CreateOrder(long Amount, string? Description);

public static class Endpoints
{
    public static void MapOrders(this WebApplication app)
    {
        var routes = app.MapGroup("/orders");
        routes.MapPost("", async (HttpContext context, CreateOrder request, IOrderService service, CancellationToken ct) =>
        {
            if (!RequestUser.TryGet(context, out var user)) return Results.BadRequest("Valid X-User-Id is required.");
            var result = await service.Create(user, request.Amount, request.Description, ct);
            return result.Error == Error.Invalid
                ? Results.UnprocessableEntity("Positive amount and description (1–500 chars) required.")
                : Results.Created($"/orders/{result.Value!.Id}", result.Value);
        });
        routes.MapGet("", async (HttpContext context, IOrderService service, CancellationToken ct) =>
        {
            if (!RequestUser.TryGet(context, out var user)) return Results.BadRequest("Valid X-User-Id is required.");
            return Results.Ok(await service.List(user, ct));
        });
        routes.MapGet("/{id:guid}", async (HttpContext context, Guid id, IOrderService service, CancellationToken ct) =>
        {
            if (!RequestUser.TryGet(context, out var user)) return Results.BadRequest("Valid X-User-Id is required.");
            var order = await service.Find(user, id, ct);
            return order is null ? Results.NotFound() : Results.Ok(order);
        });
    }
}
