using System.ComponentModel.DataAnnotations;

namespace ServiceA.Contracts;

public class UpdateCustomerRequest
{
    // Full update contract for customer data.
    [Required]
    public string Name { get; set; } = string.Empty;

    [Required]
    [EmailAddress]
    public string Email { get; set; } = string.Empty;
}
