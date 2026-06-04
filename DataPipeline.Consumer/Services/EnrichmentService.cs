using DataPipeline.Shared.Messages;

namespace DataPipeline.Consumer.Services;

public class EnrichmentService
{
    private readonly ILogger<EnrichmentService> _logger;

    public EnrichmentService(ILogger<EnrichmentService> logger)
    {
        _logger = logger;
    }

    public EnrichedDataMessage Enrich(ValidatedDataMessage validated)
    {
        var metadata = new Dictionary<string, object>
        {
            ["pipeline_version"] = "1.0",
            ["enriched_by"]      = Environment.MachineName,
            ["region"]           = "BR-SP",
            ["category"]         = CategorizeSource(validated.Source),
            ["latency_ms"]       = (DateTime.UtcNow - validated.CreatedAt).TotalMilliseconds.ToString("F0"),
        };

        // Enriquecimento específico por fonte
        var enrichedData = new Dictionary<string, object>(validated.Data);

        switch (validated.Source)
        {
            case "sensor-temp":
                if (validated.Data.TryGetValue("temp", out var temp) && temp is double t)
                {
                    enrichedData["temp_fahrenheit"] = Math.Round(t * 9.0 / 5.0 + 32, 1);
                    enrichedData["alert"] = t > 35 ? "HIGH_TEMP" : t < 5 ? "LOW_TEMP" : "NORMAL";
                }
                break;

            case "sensor-umidade":
                if (validated.Data.TryGetValue("humidity", out var hum) && hum is double h)
                    enrichedData["comfort"] = h < 40 ? "DRY" : h > 70 ? "HUMID" : "COMFORTABLE";
                break;

            case "sensor-pressao":
                if (validated.Data.TryGetValue("pressure", out var pres) && pres is double p)
                    enrichedData["weather_tendency"] = p < 1000 ? "BAIXA_PRESSAO" : "ALTA_PRESSAO";
                break;

            case "iot-device":
                if (validated.Data.TryGetValue("battery", out var bat) && bat is double b)
                    enrichedData["battery_status"] = b < 20 ? "CRITICAL" : b < 50 ? "LOW" : "OK";
                if (validated.Data.TryGetValue("signal", out var sig) && sig is double s)
                    enrichedData["signal_quality"] = s > -60 ? "EXCELLENT" : s > -75 ? "GOOD" : "POOR";
                break;
        }

        _logger.LogDebug("🔷 Enriquecido #{Id} — categoria '{Cat}'", validated.Id.ToString()[..8], metadata["category"]);

        return new EnrichedDataMessage
        {
            Id = validated.Id,
            Source = validated.Source,
            Data = enrichedData,
            Metadata = metadata,
            CreatedAt = validated.CreatedAt,
            ValidatedAt = validated.ValidatedAt,
        };
    }

    private static string CategorizeSource(string source) => source switch
    {
        "sensor-temp" or "sensor-umidade" or "sensor-pressao" => "environmental",
        "iot-device"  => "iot",
        "api-externa" => "external",
        _             => "unknown"
    };
}
