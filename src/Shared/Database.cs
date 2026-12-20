using System.Reflection;
using Dapper;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Shared;

public sealed class StorageUnavailableException(Exception cause)
    : Exception("Database operation temporarily unavailable.", cause);

public interface IUnitOfWork
{
    Task<T> Run<T>(Func<Task<T>> operation, CancellationToken ct, Func<T, bool>? commit = null);
}

public interface IDbSession : IUnitOfWork
{
    NpgsqlConnection Connection { get; }
    CommandDefinition Command(string sql, object? args, CancellationToken ct);
}

internal sealed class DbSession(NpgsqlDataSource source) : IDbSession
{
    private NpgsqlConnection? connection;
    private NpgsqlTransaction? transaction;
    public NpgsqlConnection Connection => connection ?? throw new InvalidOperationException("No active transaction.");
    private NpgsqlTransaction Transaction => transaction ?? throw new InvalidOperationException("No active transaction.");

    public async Task<T> Run<T>(Func<Task<T>> operation, CancellationToken ct, Func<T, bool>? commit = null)
    {
        try
        {
            return await Execute(operation, ct, commit);
        }
        catch (NpgsqlException ex) when (ex.IsTransient && !ct.IsCancellationRequested)
        {
            throw new StorageUnavailableException(ex);
        }
    }

    private async Task<T> Execute<T>(Func<Task<T>> operation, CancellationToken ct, Func<T, bool>? commit)
    {
        if (transaction != null) throw new InvalidOperationException("Nested transaction.");
        await using var db = await source.OpenConnectionAsync(ct);
        await using var tx = await db.BeginTransactionAsync(ct);
        connection = db;
        transaction = tx;
        try
        {
            var result = await operation();
            if (commit is null || commit(result)) await tx.CommitAsync(ct);
            else await tx.RollbackAsync(ct);
            return result;
        }
        finally
        {
            transaction = null;
            connection = null;
        }
    }

    public CommandDefinition Command(string sql, object? args, CancellationToken ct) =>
        new(sql, args, Transaction, cancellationToken: ct);
}

public interface IDatabaseMigrator { Task Migrate(CancellationToken ct); }

internal sealed class DatabaseMigrator(NpgsqlDataSource source, Assembly serviceAssembly) : IDatabaseMigrator
{
    public async Task Migrate(CancellationToken ct)
    {
        await using var db = await source.OpenConnectionAsync(ct);
        await using var tx = await db.BeginTransactionAsync(ct);
        await db.ExecuteAsync(new CommandDefinition("SELECT pg_advisory_xact_lock(187003)", transaction: tx, cancellationToken: ct));
        await db.ExecuteAsync(new CommandDefinition("CREATE TABLE IF NOT EXISTS schema_versions(version integer PRIMARY KEY)", transaction: tx, cancellationToken: ct));
        var first = await db.ExecuteAsync(new CommandDefinition("INSERT INTO schema_versions VALUES (1) ON CONFLICT DO NOTHING", transaction: tx, cancellationToken: ct));
        if (first == 1)
        {
            foreach (var sql in new[] { ReadSql(typeof(DatabaseMigrator).Assembly, "Common.sql"), ReadSql(serviceAssembly, "Initial.sql") })
                await db.ExecuteAsync(new CommandDefinition(sql, transaction: tx, cancellationToken: ct));
        }
        await tx.CommitAsync(ct);
    }

    private static string ReadSql(Assembly assembly, string suffix)
    {
        using var reader = new StreamReader(assembly.GetManifestResourceStream(
            assembly.GetManifestResourceNames().Single(x => x.EndsWith(suffix, StringComparison.Ordinal)))!);
        return reader.ReadToEnd();
    }
}

public static class DatabaseRegistration
{
    public static IServiceCollection AddDatabase(this IServiceCollection services, IConfiguration config, Assembly assembly)
    {
        services.AddSingleton(_ => NpgsqlDataSource.Create(config.GetConnectionString("Database")
            ?? throw new InvalidOperationException("ConnectionStrings:Database is required.")));
        services.AddScoped<IDbSession, DbSession>();
        services.AddScoped<IUnitOfWork>(sp => sp.GetRequiredService<IDbSession>());
        services.AddSingleton<IDatabaseMigrator>(sp => new DatabaseMigrator(sp.GetRequiredService<NpgsqlDataSource>(), assembly));
        return services;
    }
}
