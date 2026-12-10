using System.Text;
using Avro.Generic;
using Confluent.Kafka;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;

namespace DontForget;

/// <summary>Settings for the DontForget service.</summary>
public sealed class DontForgetOptions
{
    public required string KafkaBrokers { get; init; }
    public required string SchemaRegistryUrl { get; init; }
    public required Uri EmailerBaseUrl { get; init; }
    public string Topic { get; init; } = "ORG_ctm_01m1j08sx96792d2tysabvyadp__COLON__SuppliedSuggestionsTopic";
    public string GroupId { get; init; } = "boot-dont-forget";
    public HttpClient? Http { get; init; }

    /// <summary>Called with each record before it is handled. The application has no instrumentation; a test can supply this.</summary>
    public Func<ConsumeResult<string, byte[]>, Task>? BeforeEachMessage { get; init; }
}

/// <summary>A running DontForget service. Disposing it leaves the consumer group.</summary>
public sealed class RunningDontForget : IAsyncDisposable
{
    private readonly CancellationTokenSource _stop;
    private readonly Task _loop;

    internal RunningDontForget(CancellationTokenSource stop, Task loop)
    {
        _stop = stop;
        _loop = loop;
    }

    public async ValueTask DisposeAsync()
    {
        _stop.Cancel();
        try
        {
            await _loop;
        }
        catch (OperationCanceledException)
        {
        }
        _stop.Dispose();
    }
}

/// <summary>Reads Avro suggestions from the suggestions topic, and emails each one to the Emailer.</summary>
public static class DontForgetApplication
{
    /// <summary>Starts reading from the earliest message, and returns once the consumer has joined its group.</summary>
    public static async Task<RunningDontForget> StartAsync(DontForgetOptions options)
    {
        var registry = new CachedSchemaRegistryClient(new SchemaRegistryConfig { Url = options.SchemaRegistryUrl });
        var deserializer = new AvroDeserializer<GenericRecord>(registry);
        var consumer = new ConsumerBuilder<string, byte[]>(new ConsumerConfig
            {
                BootstrapServers = options.KafkaBrokers,
                GroupId = options.GroupId,
                AutoOffsetReset = AutoOffsetReset.Earliest,
                EnableAutoCommit = true,
            })
            .SetPartitionsAssignedHandler((_, _) => { })
            .Build();
        consumer.Subscribe(options.Topic);

        var emailer = new EmailerClient(options.Http ?? new HttpClient(), options.EmailerBaseUrl);
        var stop = new CancellationTokenSource();
        var loop = Task.Run(async () =>
        {
            using (consumer)
            {
                while (!stop.IsCancellationRequested)
                {
                    ConsumeResult<string, byte[]>? result;
                    try
                    {
                        result = consumer.Consume(stop.Token);
                    }
                    catch (OperationCanceledException)
                    {
                        break;
                    }
                    if (result?.Message?.Value == null)
                    {
                        continue;
                    }
                    if (options.BeforeEachMessage != null)
                    {
                        await options.BeforeEachMessage(result);
                    }
                    await HandleAsync(result, deserializer, emailer, options.Topic, stop.Token);
                }
                consumer.Close();
            }
        });

        return new RunningDontForget(stop, loop);
    }

    private static async Task HandleAsync(ConsumeResult<string, byte[]> result, AvroDeserializer<GenericRecord> deserializer, EmailerClient emailer, string topic, CancellationToken cancellationToken)
    {
        var value = await deserializer.DeserializeAsync(result.Message.Value, false, new SerializationContext(MessageComponentType.Value, topic));
        var suggestion = (GenericRecord)value["suggestion"];
        var authors = ((object[])suggestion["authors"]).Cast<string>();
        var email = SuggestionEmail.For(
            (string)value["email"],
            (string)suggestion["name"],
            (string)suggestion["edition"],
            (string)suggestion["format"],
            authors);
        await emailer.SendAsync(email, cancellationToken);
    }
}
