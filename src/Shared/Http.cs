using System.Text.Json.Serialization;
using Microsoft.AspNetCore.Builder;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging;

namespace Shared;

public static class RequestUser
{
    public static bool TryGet(HttpContext context, out Guid userId)
    {
        userId = Guid.Empty;
        return context.Request.Headers.TryGetValue("X-User-Id", out var values)
            && values.Count == 1 && Guid.TryParse(values[0], out userId) && userId != Guid.Empty;
    }
}

public static class HttpConfiguration
{
    public static void AddRequestValidation(this IServiceCollection services) =>
        services.ConfigureHttpJsonOptions(options =>
        {
            options.SerializerOptions.NumberHandling = JsonNumberHandling.Strict;
            options.SerializerOptions.AllowDuplicateProperties = false;
            options.SerializerOptions.PropertyNameCaseInsensitive = false;
            options.SerializerOptions.UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow;
        });

    public static void UseDatabaseErrors(this WebApplication app) =>
        app.Use(async (context, next) =>
        {
            try
            {
                await next(context);
            }
            catch (StorageUnavailableException ex) when (!context.Response.HasStarted)
            {
                app.Logger.LogWarning(ex, "Storage unavailable for {Path}", context.Request.Path);
                await Results.Problem(statusCode: 503, title: "Database temporarily unavailable")
                    .ExecuteAsync(context);
            }
        });
}
