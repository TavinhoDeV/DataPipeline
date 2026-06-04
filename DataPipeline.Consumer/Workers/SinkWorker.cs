using System.Text.Json;
using DataPipeline.Consumer.Data;
using DataPipeline.Consumer.Models;
using DataPipeline.Shared;
using DataPipeline.Shared.Messages;

namespace DataPipeline.Consumer.Workers;

public class SinkWorker : BaseConsumerWorker<EnrichedDataMessage>
{
    protected override string QueueName => Queues.Enriched;
    protected override string WorkerName => "SinkWorker";

    private int _processedCount = 0;

    public SinkWorker(IServiceScopeFactory scopeFactory, ILogger<SinkWorker> logger, IConfiguration config)
        : base(scopeFactory, logger, config) { }

    protected override async Task ProcessAsync(EnrichedDataMessage message, CancellationToken ct)
    {
        using var scope = ScopeFactory.CreateScope();
        var db = scope.ServiceProvider.GetRequiredService<PipelineDbContext>();

        var record = new ProcessedRecord
        {
            MessageId = message.Id,
            Source = message.Source,
            RawPayload = JsonSerializer.Serialize(message.Data),
            ProcessedPayload = JsonSerializer.Serialize(new { message.Data, message.Metadata }),
            Stage = "sink",
            Status = "ok",
            CreatedAt = message.CreatedAt,
        };

        db.ProcessedRecords.Add(record);
        await db.SaveChangesAsync(ct);

        var count = Interlocked.Increment(ref _processedCount);
        var latency = (DateTime.UtcNow - message.CreatedAt).TotalMilliseconds;

        Logger.LogInformation(
            "💾 Gravado #{Id} [{Source}] — latência total: {Lat:F0}ms — total processado: {Count}",
            message.Id.ToString()[..8], message.Source, latency, count);
    }
}
