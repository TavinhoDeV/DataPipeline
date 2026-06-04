namespace DataPipeline.Consumer.Models;

public class ProcessedRecord
{
    public int Id { get; set; }
    public Guid MessageId { get; set; }
    public string Source { get; set; } = string.Empty;
    public string RawPayload { get; set; } = string.Empty;
    public string ProcessedPayload { get; set; } = string.Empty;
    public string Stage { get; set; } = string.Empty; // "validated" | "enriched"
    public string Status { get; set; } = string.Empty; // "ok" | "error"
    public string? ErrorMessage { get; set; }
    public DateTime CreatedAt { get; set; }
    public DateTime ProcessedAt { get; set; } = DateTime.UtcNow;
}
