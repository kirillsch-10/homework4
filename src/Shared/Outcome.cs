namespace Shared;

public enum Error { None, NotFound, Conflict, Invalid }
public sealed record Outcome<T>(T? Value, Error Error)
{
    public static Outcome<T> Ok(T value) => new(value, Error.None);
    public static Outcome<T> Fail(Error error) => new(default, error);
}
