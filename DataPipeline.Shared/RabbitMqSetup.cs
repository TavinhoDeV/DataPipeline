using RabbitMQ.Client;

namespace DataPipeline.Shared;

public static class Queues
{
    public const string Raw       = "pipeline.raw";
    public const string Validated = "pipeline.validated";
    public const string Enriched  = "pipeline.enriched";
    public const string DeadLetter= "pipeline.dead-letter";
    public const string Exchange  = "pipeline.exchange";
}

public static class RabbitMqConnectionFactory
{
    public static IConnection CreateConnection(string host = "localhost", int port = 5672,
        string user = "guest", string password = "guest")
    {
        var factory = new ConnectionFactory
        {
            HostName = host,
            Port = port,
            UserName = user,
            Password = password,
            DispatchConsumersAsync = true,
            AutomaticRecoveryEnabled = true,
            NetworkRecoveryInterval = TimeSpan.FromSeconds(5),
        };
        return factory.CreateConnection("DataPipeline");
    }

    public static void DeclareQueues(IModel channel)
    {
        // Exchange do tipo direct
        channel.ExchangeDeclare(Queues.Exchange, ExchangeType.Direct, durable: true);

        // Filas com durabilidade
        foreach (var queue in new[] { Queues.Raw, Queues.Validated, Queues.Enriched, Queues.DeadLetter })
        {
            channel.QueueDeclare(queue, durable: true, exclusive: false, autoDelete: false);
            channel.QueueBind(queue, Queues.Exchange, routingKey: queue);
        }
    }
}
