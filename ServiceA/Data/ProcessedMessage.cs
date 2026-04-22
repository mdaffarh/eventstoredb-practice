namespace ServiceA.Data;

public class ProcessedMessage
{
    public long Id { get; set; }
    public string EventId { get; set; } = string.Empty;
    public DateTime ProcessedAtUtc { get; set; }
}
