using System;
using System.Collections.Generic;
using System.Text;
using System.Text.Json.Serialization;

namespace SharedModels;

public class CustomerCreated
{
    public int Id { get; set; }
    // Stable cross-service identifier used for update events.
    public Guid CustomerId { get; set; }
    public string Name { get; set; } = string.Empty;
    public string Email { get; set; } = string.Empty;
    // Projection ordering guard: the highest EventStore event number applied to this row.
    [JsonIgnore]
    public long LastAppliedEventNumber { get; set; }
}