namespace DataPipeline.Shared.Messages;

/// <summary>
/// Mensagem enviada pelo Producer para a fila RAW.
/// Representa um registro de dado bruto a ser processado.
/// </summary>
public record RawDataMessage
{
    public Guid Id { get; init; } = Guid.NewGuid();
    public string Source { get; init; } = string.Empty;
    public string Payload { get; init; } = string.Empty;
    public DateTime CreatedAt { get; init; } = DateTime.UtcNow;
}

/// <summary>
/// Mensagem enviada após validação para a fila VALIDATED.
/// </summary>
public record ValidatedDataMessage
{
    public Guid Id { get; init; }
    public string Source { get; init; } = string.Empty;
    public Dictionary<string, object> Data { get; init; } = new();
    public DateTime CreatedAt { get; init; }
    public DateTime ValidatedAt { get; init; } = DateTime.UtcNow;
}

/// <summary>
/// Mensagem final após enriquecimento para a fila ENRICHED.
/// </summary>
public record EnrichedDataMessage
{
    public Guid Id { get; init; }
    public string Source { get; init; } = string.Empty;
    public Dictionary<string, object> Data { get; init; } = new();
    public Dictionary<string, object> Metadata { get; init; } = new();
    public DateTime CreatedAt { get; init; }
    public DateTime ValidatedAt { get; init; }
    public DateTime EnrichedAt { get; init; } = DateTime.UtcNow;
}

/// <summary>
/// Mensagem de erro enviada para a fila DEAD-LETTER.
/// </summary>
public record DeadLetterMessage
{
    public Guid OriginalId { get; init; }
    public string Queue { get; init; } = string.Empty;
    public string Error { get; init; } = string.Empty;
    public string OriginalPayload { get; init; } = string.Empty;
    public DateTime FailedAt { get; init; } = DateTime.UtcNow;
}
