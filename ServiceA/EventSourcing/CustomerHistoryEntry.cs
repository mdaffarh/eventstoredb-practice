namespace ServiceA.EventSourcing;

public class CustomerHistoryEntry
{
    public string EventType { get; set; } = string.Empty;
    public Guid CustomerId { get; set; }
    public string Name { get; set; } = string.Empty;
    public string Email { get; set; } = string.Empty;
    public DateTime OccurredAtUtc { get; set; }
}
