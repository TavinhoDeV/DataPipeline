using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using DataPipeline.Shared;
using DataPipeline.Shared.Messages;

namespace DataPipeline.Producer.Services;

public class ProducerService : IDisposable
{
    private readonly IConnection _connection;
    private readonly IModel _channel;
    private readonly ILogger<ProducerService> _logger;

    private static readonly string[] Sources = { "sensor-temp", "sensor-umidade", "sensor-pressao", "api-externa", "iot-device" };
    private static readonly Random Rng = new();

    public ProducerService(ILogger<ProducerService> logger, IConfiguration config)
    {
        _logger = logger;
        var host = config["RabbitMQ:Host"] ?? "localhost";
        _connection = RabbitMqConnectionFactory.CreateConnection(host);
        _channel = _connection.CreateModel();
        RabbitMqConnectionFactory.DeclareQueues(_channel);
        _logger.LogInformation("Producer conectado ao RabbitMQ em {Host}", host);
    }

    public void PublishBatch(int count = 5)
    {
        for (int i = 0; i < count; i++)
        {
            var msg = GerarMensagem();
            Publish(msg);
        }
        _logger.LogInformation("📤 Lote de {Count} mensagens publicado na fila {Queue}", count, Queues.Raw);
    }

    public void Publish(RawDataMessage message)
    {
        var body = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(message));
        var props = _channel.CreateBasicProperties();
        props.Persistent = true;
        props.MessageId = message.Id.ToString();
        props.Timestamp = new AmqpTimestamp(DateTimeOffset.UtcNow.ToUnixTimeSeconds());
        props.ContentType = "application/json";

        _channel.BasicPublish(
            exchange: Queues.Exchange,
            routingKey: Queues.Raw,
            basicProperties: props,
            body: body);

        _logger.LogDebug("  → Publicado #{Id} de '{Source}'", message.Id.ToString()[..8], message.Source);
    }

    private static RawDataMessage GerarMensagem()
    {
        var source = Sources[Rng.Next(Sources.Length)];
        var payload = source switch
        {
            "sensor-temp"     => JsonSerializer.Serialize(new { temp = Math.Round(15 + Rng.NextDouble() * 25, 1), unit = "C" }),
            "sensor-umidade"  => JsonSerializer.Serialize(new { humidity = Rng.Next(30, 95), unit = "%" }),
            "sensor-pressao"  => JsonSerializer.Serialize(new { pressure = Math.Round(980 + Rng.NextDouble() * 40, 2), unit = "hPa" }),
            "api-externa"     => JsonSerializer.Serialize(new { value = Rng.Next(1000, 9999), status = "ok", region = "BR" }),
            "iot-device"      => JsonSerializer.Serialize(new { device_id = Rng.Next(1, 50), signal = Rng.Next(-90, -30), battery = Rng.Next(10, 100) }),
            _                 => "{}"
        };

        return new RawDataMessage { Source = source, Payload = payload };
    }

    public void Dispose()
    {
        _channel.Close();
        _connection.Close();
    }
}
