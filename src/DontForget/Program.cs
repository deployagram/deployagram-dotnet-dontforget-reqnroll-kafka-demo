using DontForget;

var options = new DontForgetOptions
{
    KafkaBrokers = Environment.GetEnvironmentVariable("KAFKA_BROKERS") ?? "localhost:9092",
    SchemaRegistryUrl = Environment.GetEnvironmentVariable("SCHEMA_REGISTRY_URL") ?? "http://localhost:8081",
    EmailerBaseUrl = new Uri(Environment.GetEnvironmentVariable("EMAILER_BASE_URL") ?? "http://localhost:9001"),
};

await using var application = await DontForgetApplication.StartAsync(options);
Console.WriteLine($"Reading {options.KafkaBrokers} with schemas from {options.SchemaRegistryUrl}, emailing via {options.EmailerBaseUrl}");
await Task.Delay(Timeout.Infinite);
