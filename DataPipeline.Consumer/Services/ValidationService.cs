using System.Text.Json;
using DataPipeline.Shared.Messages;

namespace DataPipeline.Consumer.Services;

public class ValidationService
{
    private readonly ILogger<ValidationService> _logger;

    public ValidationService(ILogger<ValidationService> logger)
    {
        _logger = logger;
    }

    public (ValidatedDataMessage? result, string? error) Validate(RawDataMessage raw)
    {
        try
        {
            if (string.IsNullOrWhiteSpace(raw.Payload))
                return (null, "Payload vazio.");

            if (string.IsNullOrWhiteSpace(raw.Source))
                return (null, "Source não informado.");

            var data = JsonSerializer.Deserialize<Dictionary<string, JsonElement>>(raw.Payload);
            if (data == null || data.Count == 0)
                return (null, "Payload não é um JSON válido ou está vazio.");

            // Converte JsonElement para tipos primitivos
            var parsed = new Dictionary<string, object>();
            foreach (var (key, val) in data)
            {
                parsed[key] = val.ValueKind switch
                {
                    JsonValueKind.Number => val.TryGetDouble(out var d) ? d : (object)val.GetRawText(),
                    JsonValueKind.String => val.GetString() ?? "",
                    JsonValueKind.True   => true,
                    JsonValueKind.False  => false,
                    _                   => val.GetRawText()
                };
            }

            _logger.LogDebug("✅ Validado #{Id} de '{Source}' — {Fields} campos", raw.Id.ToString()[..8], raw.Source, parsed.Count);

            return (new ValidatedDataMessage
            {
                Id = raw.Id,
                Source = raw.Source,
                Data = parsed,
                CreatedAt = raw.CreatedAt,
            }, null);
        }
        catch (Exception ex)
        {
            return (null, $"Erro na validação: {ex.Message}");
        }
    }
}
