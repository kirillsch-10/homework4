namespace Orders.Domain;

public sealed record Order(Guid Id, Guid UserId, long Amount, string Description,
    string Status, DateTime CreatedAt, Guid? PaymentId, string? FailureReason)
{
    public const string New = "NEW";
    public const string Finished = "FINISHED";
    public const string Cancelled = "CANCELLED";

    public static Order Create(Guid userId, long amount, string description) =>
        new(Guid.NewGuid(), userId, amount, description, New, DateTime.UtcNow, null, null);

    public bool Matches(PaymentResult result) =>
        Id == result.OrderId && UserId == result.UserId && Amount == result.Amount &&
        PaymentId == result.PaymentId && Status == result.Status && FailureReason == result.Reason;
}

public sealed record PaymentResult(Guid OrderId, Guid UserId, long Amount,
    Guid PaymentId, Guid MessageId, string? Reason)
{
    public string Status => Reason is null ? Order.Finished : Order.Cancelled;
}
