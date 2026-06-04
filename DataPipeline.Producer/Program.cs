using Serilog;
using DataPipeline.Producer;
using DataPipeline.Producer.Services;
using Microsoft.Extensions.Hosting;
Log.Logger = new LoggerConfiguration()
    .WriteTo.Console(outputTemplate: "{Timestamp:HH:mm:ss} [{Level:u3}] [PRODUCER] {Message:lj}{NewLine}{Exception}")
    .CreateLogger();

var builder = Host.CreateApplicationBuilder(args);
builder.Logging.AddSerilog();

builder.Services.AddScoped<ProducerService>();
builder.Services.AddHostedService<ProducerWorker>();

await builder.Build().RunAsync();
