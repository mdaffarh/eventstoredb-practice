namespace SharedModels;

public class IntegrationEventEnvelope
{
    public string EventType { get; set; } = string.Empty;
    public string Payload { get; set; } = string.Empty;
}
