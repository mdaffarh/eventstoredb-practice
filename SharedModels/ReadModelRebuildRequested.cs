namespace SharedModels;

public class ReadModelRebuildRequested
{
    public Guid RequestId { get; set; }
    public bool Full { get; set; }
    public string RequestedByService { get; set; } = string.Empty;
    public DateTime RequestedAtUtc { get; set; }
}
