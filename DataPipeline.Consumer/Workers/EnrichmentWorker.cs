using System.Text.Json;
using DataPipeline.Consumer.Data;
using DataPipeline.Consumer.Models;
using DataPipeline.Consumer.Services;
using DataPipeline.Shared;
using DataPipeline.Shared.Messages;

namespace DataPipeline.Consumer.Workers;

public class EnrichmentWorker : BaseConsumerWorker<ValidatedDataMessage>
{
    protected override string QueueName => Queues.Validated;
    protected override string WorkerName => "EnrichmentWorker";

    public EnrichmentWorker(IServiceScopeFactory scopeFactory, ILogger<EnrichmentWorker> logger, IConfiguration config)
        : base(scopeFactory, logger, config) { }

    protected override async Task ProcessAsync(ValidatedDataMessage message, CancellationToken ct)
    {
        using var scope = ScopeFactory.CreateScope();
        var enricher = scope.ServiceProvider.GetRequiredService<EnrichmentService>();
        var db = scope.ServiceProvider.GetRequiredService<PipelineDbContext>();
        var channel = scope.ServiceProvider.GetRequiredService<RabbitMQ.Client.IModel>();

        var enriched = enricher.Enrich(message);

        var record = new ProcessedRecord
        {
            MessageId = message.Id,
            Source = message.Source,
            RawPayload = JsonSerializer.Serialize(message.Data),
            ProcessedPayload = JsonSerializer.Serialize(enriched.Data),
            Stage = "enriched",
            Status = "ok",
            CreatedAt = message.CreatedAt,
        };

        db.ProcessedRecords.Add(record);
        await db.SaveChangesAsync(ct);

        // Publica resultado final
        PublishNext(channel, Queues.Enriched, enriched);

        Logger.LogInformation("🔷 Enriquecido #{Id} [{Source}] — {Fields} campos no resultado",
            message.Id.ToString()[..8], message.Source, enriched.Data.Count);
    }
}
