using Microsoft.EntityFrameworkCore;
using RabbitMQ.Client;
using Serilog;
using DataPipeline.Consumer;
using DataPipeline.Consumer.Data;
using DataPipeline.Consumer.Services;
using DataPipeline.Consumer.Workers;
using DataPipeline.Shared;
using Microsoft.Extensions.Hosting;

Log.Logger = new LoggerConfiguration()
    .WriteTo.Console(outputTemplate: "{Timestamp:HH:mm:ss} [{Level:u3}] [CONSUMER] {Message:lj}{NewLine}{Exception}")
    .WriteTo.File("logs/consumer-.txt", rollingInterval: RollingInterval.Day)
    .CreateLogger();

var builder = Host.CreateApplicationBuilder(args);
builder.Logging.AddSerilog();

// Banco de dados
builder.Services.AddDbContext<PipelineDbContext>(opt =>
    opt.UseSqlite(builder.Configuration.GetConnectionString("DefaultConnection") ?? "Data Source=pipeline.db"));

// Canal RabbitMQ compartilhado para publicação
builder.Services.AddSingleton<IConnection>(_ =>
{
    var host = builder.Configuration["RabbitMQ:Host"] ?? "localhost";
    return RabbitMqConnectionFactory.CreateConnection(host);
});

builder.Services.AddScoped<IModel>(sp =>
{
    var conn = sp.GetRequiredService<IConnection>();
    var channel = conn.CreateModel();
    RabbitMqConnectionFactory.DeclareQueues(channel);
    return channel;
});

// Serviços de processamento
builder.Services.AddScoped<ValidationService>();
builder.Services.AddScoped<EnrichmentService>();

// Workers do pipeline (rodam em paralelo)
builder.Services.AddHostedService<ValidationWorker>();
builder.Services.AddHostedService<EnrichmentWorker>();
builder.Services.AddHostedService<SinkWorker>();

var app = builder.Build();

// Migrate banco
using (var scope = app.Services.CreateScope())
{
    var db = scope.ServiceProvider.GetRequiredService<PipelineDbContext>();
    db.Database.Migrate();
}

Log.Information("🚀 Consumer iniciado — 3 workers ativos: Validation → Enrichment → Sink");

await app.RunAsync();
