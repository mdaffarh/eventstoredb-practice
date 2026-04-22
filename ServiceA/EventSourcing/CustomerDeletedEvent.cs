namespace ServiceA.EventSourcing;

public class CustomerDeletedEvent
{
    public Guid CustomerId { get; set; }
    public DateTime OccurredAtUtc { get; set; }
}
