namespace Payments.Domain;

public sealed record Account(Guid Id, Guid UserId, long Balance);
public sealed record Payment(Guid Id, Guid OrderId, Guid UserId, long Amount, string Status, string? FailureReason);
public sealed record InboxEntry(Guid MessageId, string Payload, string State, int Attempts, long Revision, bool Replaced, string? LastError);
