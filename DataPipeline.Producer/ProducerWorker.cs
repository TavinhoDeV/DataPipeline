using DataPipeline.Producer.Services;

namespace DataPipeline.Producer;

public class ProducerWorker : BackgroundService
{
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ILogger<ProducerWorker> _logger;
    private readonly IConfiguration _config;

    public ProducerWorker(IServiceScopeFactory scopeFactory, ILogger<ProducerWorker> logger, IConfiguration config)
    {
        _scopeFactory = scopeFactory;
        _logger = logger;
        _config = config;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var intervalSeconds = _config.GetValue<int>("Producer:IntervalSeconds", 5);
        var batchSize       = _config.GetValue<int>("Producer:BatchSize", 3);

        _logger.LogInformation("🚀 Producer iniciado — publicando {Batch} mensagens a cada {Interval}s", batchSize, intervalSeconds);

        using var scope = _scopeFactory.CreateScope();
        var producer = scope.ServiceProvider.GetRequiredService<ProducerService>();

        while (!stoppingToken.IsCancellationRequested)
        {
            producer.PublishBatch(batchSize);
            await Task.Delay(TimeSpan.FromSeconds(intervalSeconds), stoppingToken);
        }

        _logger.LogInformation("Producer encerrado.");
    }
}
