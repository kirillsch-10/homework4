using System.Text.Json;
using System.Text.Json.Serialization;

namespace Contracts;

public static class MessageTypes
{
    public const string Request = "ProcessPayment";
    public const string Success = "PaymentSucceeded";
    public const string Failure = "PaymentFailed";
    public const string Missing = "ACCOUNT_NOT_FOUND";
    public const string Insufficient = "INSUFFICIENT_FUNDS";
    public const string Requests = "payment.requests";
    public const string Results = "payment.results";
}

public sealed record PaymentMessage(
    Guid MessageId, Guid CorrelationId, Guid OrderId, Guid UserId, long Amount,
    string Type, int Version = 1, Guid? PaymentId = null, string? Reason = null)
{
    public static PaymentMessage Request(Guid orderId, Guid userId, long amount) =>
        new(Guid.NewGuid(), orderId, orderId, userId, amount, MessageTypes.Request);

    public PaymentMessage Result(Guid paymentId, string? reason) =>
        new(Guid.NewGuid(), CorrelationId, OrderId, UserId, Amount,
            reason is null ? MessageTypes.Success : MessageTypes.Failure, 1, paymentId, reason);
}

public static class MessageJson
{
    private static readonly JsonSerializerOptions Options = new(JsonSerializerDefaults.Web)
    {
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
        NumberHandling = JsonNumberHandling.Strict,
        PropertyNameCaseInsensitive = false,
        AllowDuplicateProperties = false
    };

    public static string Write(PaymentMessage message) => JsonSerializer.Serialize(message, Options);

    public static PaymentMessage Read(string json, string queue)
    {
        using var document = JsonDocument.Parse(json);
        var root = document.RootElement;
        if (root.ValueKind != JsonValueKind.Object)
            throw new JsonException("Expected an object.");

        var fields = new HashSet<string>(StringComparer.Ordinal);
        foreach (var field in root.EnumerateObject())
            if (!fields.Add(field.Name)) throw new JsonException("Duplicate field.");

        string[] common = ["messageId", "correlationId", "orderId", "userId", "amount", "type", "version"];
        var m = JsonSerializer.Deserialize<PaymentMessage>(json, Options)
            ?? throw new JsonException("Empty message.");
        var expected = new HashSet<string>(common, StringComparer.Ordinal);
        if (queue == MessageTypes.Results)
        {
            expected.Add("paymentId");
            if (m.Type == MessageTypes.Failure) expected.Add("reason");
        }

        bool result = m.PaymentId is Guid id && id != Guid.Empty &&
            ((m.Type == MessageTypes.Success && m.Reason is null) ||
             (m.Type == MessageTypes.Failure && m.Reason is MessageTypes.Missing or MessageTypes.Insufficient));
        bool validType = queue == MessageTypes.Requests
            ? m.Type == MessageTypes.Request && m.PaymentId is null && m.Reason is null
            : queue == MessageTypes.Results && result;
        if (!fields.SetEquals(expected) || !validType || m.Version != 1 ||
            m.MessageId == Guid.Empty || m.OrderId == Guid.Empty || m.UserId == Guid.Empty ||
            m.CorrelationId != m.OrderId || m.Amount <= 0 ||
            root.GetProperty("amount").ValueKind != JsonValueKind.Number ||
            root.GetProperty("version").ValueKind != JsonValueKind.Number)
            throw new JsonException("Invalid message contract.");
        return m;
    }
}
