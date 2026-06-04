using System.Text;
using System.Text.Json;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using DataPipeline.Shared;

namespace DataPipeline.Consumer.Workers;

public abstract class BaseConsumerWorker<TMessage> : BackgroundService
{
    protected readonly IServiceScopeFactory ScopeFactory;
    protected readonly ILogger Logger;
    protected readonly IConfiguration Config;
    private IConnection? _connection;
    private IModel? _channel;

    protected abstract string QueueName { get; }
    protected abstract string WorkerName { get; }

    protected BaseConsumerWorker(IServiceScopeFactory scopeFactory, ILogger logger, IConfiguration config)
    {
        ScopeFactory = scopeFactory;
        Logger = logger;
        Config = config;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        // Aguarda RabbitMQ iniciar
        await Task.Delay(2000, stoppingToken);

        var host = Config["RabbitMQ:Host"] ?? "localhost";
        _connection = RabbitMqConnectionFactory.CreateConnection(host);
        _channel = _connection.CreateModel();
        RabbitMqConnectionFactory.DeclareQueues(_channel);
        _channel.BasicQos(prefetchSize: 0, prefetchCount: 10, global: false);

        Logger.LogInformation("👂 {Worker} escutando a fila '{Queue}'", WorkerName, QueueName);

        var consumer = new AsyncEventingBasicConsumer(_channel);
        consumer.Received += async (_, ea) =>
        {
            try
            {
                var json = Encoding.UTF8.GetString(ea.Body.ToArray());
                var message = JsonSerializer.Deserialize<TMessage>(json);

                if (message is not null)
                    await ProcessAsync(message, stoppingToken);

                _channel.BasicAck(ea.DeliveryTag, multiple: false);
            }
            catch (Exception ex)
            {
                Logger.LogError(ex, "❌ Erro ao processar mensagem — {Worker}", WorkerName);
                _channel.BasicNack(ea.DeliveryTag, multiple: false, requeue: false);
            }
        };

        _channel.BasicConsume(QueueName, autoAck: false, consumer: consumer);

        // Mantém o worker rodando
        await Task.Delay(Timeout.Infinite, stoppingToken);
    }

    protected abstract Task ProcessAsync(TMessage message, CancellationToken ct);

    protected void PublishNext<TNext>(IModel channel, string queue, TNext message)
    {
        var body = Encoding.UTF8.GetBytes(JsonSerializer.Serialize(message));
        var props = channel.CreateBasicProperties();
        props.Persistent = true;
        channel.BasicPublish(Queues.Exchange, routingKey: queue, basicProperties: props, body: body);
    }

    public override void Dispose()
    {
        _channel?.Close();
        _connection?.Close();
        base.Dispose();
    }
}
