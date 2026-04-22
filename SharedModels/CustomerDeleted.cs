namespace SharedModels;

public class CustomerDeleted
{
    public Guid CustomerId { get; set; }
    public DateTime OccurredAtUtc { get; set; }
}
