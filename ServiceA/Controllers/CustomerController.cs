using Microsoft.AspNetCore.Mvc;
using Microsoft.EntityFrameworkCore;
using SharedModels;
using ServiceA.Data;
using ServiceA.Contracts;
using ServiceA.EventSourcing;

namespace ServiceA.Controllers;

[ApiController]
[Route("customers")]
public class CustomerController : ControllerBase
{
    private readonly ServiceA.Data.AppDbContext _db;
    private readonly CustomerEventStore _customerEventStore;

    public CustomerController(ServiceA.Data.AppDbContext db, CustomerEventStore customerEventStore)
    {
        _db = db;
        _customerEventStore = customerEventStore;
    }

    [HttpGet]
    public async Task<IActionResult> GetCustomers(CancellationToken cancellationToken)
    {
        // Best practice for query side: read from local read model database (fast + stable).
        var list = await _db.Customers
            .AsNoTracking()
            .OrderBy(x => x.Id)
            .ToListAsync(cancellationToken);

        return Ok(list);
    }


    [HttpPost]
    public async Task<IActionResult> Create(CreateCustomerRequest request, CancellationToken cancellationToken)
    {
        var customerId = Guid.NewGuid();

        try
        {
            // Write event first so command side remains event-sourced.
            await _customerEventStore.AppendCustomerCreatedAsync(customerId, request, cancellationToken);
        }
        catch (Exception ex)
        {
            // Fail fast instead of hanging request when EventStore is unavailable.
            return StatusCode(StatusCodes.Status503ServiceUnavailable, $"EventStore unavailable: {ex.Message}");
        }

        return Accepted();
    }

    [HttpPut("{id:int}")]
    public async Task<IActionResult> Update(int id, UpdateCustomerRequest request, CancellationToken cancellationToken)
    {
        // Use local read model to resolve stable CustomerId from API id.
        var existing = await _db.Customers.FirstOrDefaultAsync(x => x.Id == id, cancellationToken);
        if (existing is null)
        {
            return NotFound();
        }

        if (existing.CustomerId == Guid.Empty)
        {
            // Backfill old records created before CustomerId was introduced.
            existing.CustomerId = Guid.NewGuid();
            await _db.SaveChangesAsync(cancellationToken);
        }

        try
        {
            await _customerEventStore.AppendCustomerUpdatedAsync(existing.CustomerId, request, cancellationToken);
        }
        catch (Exception ex)
        {
            return StatusCode(StatusCodes.Status503ServiceUnavailable, $"EventStore unavailable: {ex.Message}");
        }

        return Accepted();
    }

    [HttpDelete("{id:int}")]
    public async Task<IActionResult> Delete(int id, CancellationToken cancellationToken)
    {
        // Resolve stable CustomerId from read model id so delete event targets correct aggregate identity.
        var existing = await _db.Customers.FirstOrDefaultAsync(x => x.Id == id, cancellationToken);
        if (existing is null)
        {
            return NotFound();
        }

        if (existing.CustomerId == Guid.Empty)
        {
            return BadRequest("CustomerId is missing for this customer record.");
        }

        try
        {
            await _customerEventStore.AppendCustomerDeletedAsync(existing.CustomerId, cancellationToken);
        }
        catch (Exception ex)
        {
            return StatusCode(StatusCodes.Status503ServiceUnavailable, $"EventStore unavailable: {ex.Message}");
        }

        return Accepted();
    }

  
    [HttpGet("{id:int}/history")]
    public async Task<IActionResult> GetCustomerHistory(int id, CancellationToken cancellationToken)
    {
        // Resolve stable CustomerId first because EventStore events are keyed by CustomerId.
        var existing = await _db.Customers
            .AsNoTracking()
            .FirstOrDefaultAsync(x => x.Id == id, cancellationToken);

        if (existing is null)
        {
            return NotFound();
        }

        try
        {
            var history = await _customerEventStore.GetCustomerHistoryAsync(existing.CustomerId, cancellationToken);
            return Ok(history);
        }
        catch (Exception ex)
        {
            return StatusCode(StatusCodes.Status503ServiceUnavailable, $"EventStore unavailable: {ex.Message}");
        }
    }

    [HttpGet("{id:int}/time-travel")]
    public async Task<IActionResult> GetCustomerAsOf(int id, [FromQuery] DateTimeOffset asOfUtc, CancellationToken cancellationToken)
    {
        // Query one customer snapshot at a specific UTC point in time.
        if (asOfUtc == default)
        {
            return BadRequest("Query parameter 'asOfUtc' is required (ISO-8601 UTC).");
        }

        var existing = await _db.Customers
            .AsNoTracking()
            .FirstOrDefaultAsync(x => x.Id == id, cancellationToken);

        if (existing is null)
        {
            return NotFound();
        }

        try
        {
            var snapshot = await _customerEventStore.GetCustomerAsOfAsync(existing.CustomerId, asOfUtc.UtcDateTime, cancellationToken);
            if (snapshot is null)
            {
                return NotFound($"No customer state found at {asOfUtc.UtcDateTime:O}.");
            }

            return Ok(new
            {
                asOfUtc = asOfUtc.UtcDateTime,
                customer = snapshot
            });
        }
        catch (Exception ex)
        {
            return StatusCode(StatusCodes.Status503ServiceUnavailable, $"EventStore unavailable: {ex.Message}");
        }
    }

    [HttpPost("rebuild-read-model")]
    public async Task<IActionResult> RebuildReadModel([FromQuery] bool full = false, CancellationToken cancellationToken = default)
    {
        try
        {
            // Best-practice default is safe upsert. Set ?full=true only for destructive reset.
            var result = full
                ? await RebuildFullAsync(cancellationToken)
                : await RebuildSafeAsync(cancellationToken);

            // Reuse this endpoint to also request ServiceB rebuild through EventStore command stream.
            await _customerEventStore.AppendReadModelRebuildRequestedAsync(full, "ServiceA", cancellationToken);

            return Ok(result);
        }
        catch (Exception ex)
        {
            return StatusCode(StatusCodes.Status503ServiceUnavailable, $"Rebuild failed: {ex.Message}");
        }
    }

    [HttpPost("rebuild-read-model/dry-run")]
    public async Task<IActionResult> RebuildReadModelDryRun(CancellationToken cancellationToken)
    {
        try
        {
            // Dry-run helps validate impact before writing any data.
            var report = await AnalyzeRebuildAsync(cancellationToken);
            return Ok(report);
        }
        catch (Exception ex)
        {
            return StatusCode(StatusCodes.Status503ServiceUnavailable, $"Rebuild dry-run failed: {ex.Message}");
        }
    }

    private async Task<RebuildResult> RebuildSafeAsync(CancellationToken cancellationToken)
    {
        var projectedByCustomerId = (await _customerEventStore.GetCustomersAsync(cancellationToken))
            .Where(x => x.CustomerId != Guid.Empty)
            .GroupBy(x => x.CustomerId)
            .Select(g => g.Last())
            .ToDictionary(x => x.CustomerId, x => x);

        var result = new RebuildResult { Mode = "safe-upsert", ProjectedCount = projectedByCustomerId.Count };
        var executionStrategy = _db.Database.CreateExecutionStrategy();

        // SQL retry strategy requires transaction block to run inside execution strategy.
        await executionStrategy.ExecuteAsync(async () =>
        {
            await using var tx = await _db.Database.BeginTransactionAsync(cancellationToken);

            var projectedIds = projectedByCustomerId.Keys.ToList();
            var existingRows = projectedIds.Count == 0
                ? new List<CustomerCreated>()
                : await _db.Customers.Where(x => projectedIds.Contains(x.CustomerId)).ToListAsync(cancellationToken);

            result.UpdatedCount = existingRows.Count;

            foreach (var existing in existingRows)
            {
                if (!projectedByCustomerId.TryGetValue(existing.CustomerId, out var projected))
                {
                    continue;
                }

                existing.Name = projected.Name;
                existing.Email = projected.Email;
                projectedByCustomerId.Remove(existing.CustomerId);
            }

            result.InsertedCount = projectedByCustomerId.Count;
            if (result.InsertedCount > 0)
            {
                _db.Customers.AddRange(projectedByCustomerId.Values.Select(x => new CustomerCreated
                {
                    CustomerId = x.CustomerId,
                    Name = x.Name,
                    Email = x.Email,
                    LastAppliedEventNumber = x.LastAppliedEventNumber
                }));
            }

            await _db.SaveChangesAsync(cancellationToken);
            await tx.CommitAsync(cancellationToken);
        });

        return result;
    }

    private async Task<RebuildResult> RebuildFullAsync(CancellationToken cancellationToken)
    {
        var projectedRows = (await _customerEventStore.GetCustomersAsync(cancellationToken))
            .Where(x => x.CustomerId != Guid.Empty) // filter invalid rows
            .GroupBy(x => x.CustomerId) // group per cust id
            .Select(g => g.Last()) // take only one final row or latest state
            .Select(x => new CustomerCreated
            {
                CustomerId = x.CustomerId,
                Name = x.Name,
                Email = x.Email,
                LastAppliedEventNumber = x.LastAppliedEventNumber
            })
            .ToList();

        var result = new RebuildResult
        {
            Mode = "full-rebuild",
            ProjectedCount = projectedRows.Count,
            RebuiltCount = projectedRows.Count
        };

        var executionStrategy = _db.Database.CreateExecutionStrategy();
        await executionStrategy.ExecuteAsync(async () =>
        {
            await using var tx = await _db.Database.BeginTransactionAsync(cancellationToken);

            await _db.Customers.ExecuteDeleteAsync(cancellationToken);

            if (projectedRows.Count > 0)
            {
                _db.Customers.AddRange(projectedRows);
            }

            await _db.SaveChangesAsync(cancellationToken);
            await tx.CommitAsync(cancellationToken);
        });

        return result;
    }

    private async Task<RebuildResult> AnalyzeRebuildAsync(CancellationToken cancellationToken)
    {
        var projectedByCustomerId = (await _customerEventStore.GetCustomersAsync(cancellationToken))
            .Where(x => x.CustomerId != Guid.Empty)
            .GroupBy(x => x.CustomerId)
            .Select(g => g.Last())
            .ToDictionary(x => x.CustomerId, x => x);

        var projectedIds = projectedByCustomerId.Keys.ToList();
        var updatedCount = projectedIds.Count == 0
            ? 0
            : await _db.Customers.CountAsync(x => projectedIds.Contains(x.CustomerId), cancellationToken);

        var orphanCount = projectedIds.Count == 0
            ? await _db.Customers.CountAsync(x => x.CustomerId != Guid.Empty, cancellationToken)
            : await _db.Customers.CountAsync(x => x.CustomerId != Guid.Empty && !projectedIds.Contains(x.CustomerId), cancellationToken);

        return new RebuildResult
        {
            Mode = "dry-run",
            ProjectedCount = projectedByCustomerId.Count,
            UpdatedCount = updatedCount,
            InsertedCount = projectedByCustomerId.Count - updatedCount,
            OrphanCount = orphanCount
        };
    }

    private sealed class RebuildResult
    {
        public string Mode { get; set; } = string.Empty;
        public int ProjectedCount { get; set; }
        public int UpdatedCount { get; set; }
        public int InsertedCount { get; set; }
        public int RebuiltCount { get; set; }
        public int OrphanCount { get; set; }
    }
}