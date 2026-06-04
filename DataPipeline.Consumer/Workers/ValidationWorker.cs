using System.Text.Json;
using DataPipeline.Consumer.Data;
using DataPipeline.Consumer.Models;
using DataPipeline.Consumer.Services;
using DataPipeline.Shared;
using DataPipeline.Shared.Messages;

namespace DataPipeline.Consumer.Workers;

public class ValidationWorker : BaseConsumerWorker<RawDataMessage>
{
    protected override string QueueName => Queues.Raw;
    protected override string WorkerName => "ValidationWorker";

    public ValidationWorker(IServiceScopeFactory scopeFactory, ILogger<ValidationWorker> logger, IConfiguration config)
        : base(scopeFactory, logger, config) { }

    protected override async Task ProcessAsync(RawDataMessage message, CancellationToken ct)
    {
        using var scope = ScopeFactory.CreateScope();
        var validator = scope.ServiceProvider.GetRequiredService<ValidationService>();
        var db = scope.ServiceProvider.GetRequiredService<PipelineDbContext>();
        var channel = scope.ServiceProvider.GetRequiredService<RabbitMQ.Client.IModel>();

        var (validated, error) = validator.Validate(message);

        var record = new ProcessedRecord
        {
            MessageId = message.Id,
            Source = message.Source,
            RawPayload = message.Payload,
            Stage = "validated",
        };

        if (error is not null)
        {
            record.Status = "error";
            record.ErrorMessage = error;
            record.ProcessedPayload = "{}";
            Logger.LogWarning("⚠️  Validação falhou #{Id}: {Error}", message.Id.ToString()[..8], error);

            // Envia para dead-letter
            PublishNext(channel, Queues.DeadLetter, new DeadLetterMessage
            {
                OriginalId = message.Id,
                Queue = QueueName,
                Error = error,
                OriginalPayload = message.Payload,
            });
        }
        else
        {
            record.Status = "ok";
            record.ProcessedPayload = JsonSerializer.Serialize(validated!.Data);
            Logger.LogInformation("✅ Validado #{Id} [{Source}]", message.Id.ToString()[..8], message.Source);

            // Avança para próxima etapa
            PublishNext(channel, Queues.Validated, validated!);
        }

        db.ProcessedRecords.Add(record);
        await db.SaveChangesAsync(ct);
    }
}
