using Payments.Application;

namespace Payments.Infrastructure;

internal sealed class InboxWorker(IServiceScopeFactory scopes, ILogger<InboxWorker> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken ct)
    {
        int delay = 1;
        while (!ct.IsCancellationRequested)
        {
            try
            {
                await using var scope = scopes.CreateAsyncScope();
                var hasWork = await scope.ServiceProvider.GetRequiredService<IPaymentProcessor>().ProcessNext(ct);
                delay = 1;
                if (!hasWork) await Task.Delay(200, ct);
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                logger.LogWarning(ex, "Inbox worker retry in {Delay}s", delay);
                await Task.Delay(TimeSpan.FromSeconds(delay), ct);
                delay = Math.Min(delay * 2, 60);
            }
            catch (Exception) when (ct.IsCancellationRequested) { return; }
        }
    }
}
