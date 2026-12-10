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

    /// <summary>Called with each record before it is handled. The application itself does nothing with it; a test can supply this.</summary>
    public Func<Confluent.Kafka.ConsumeResult<string, byte[]>, Task>? BeforeEachMessage { get; init; }
}

/// <summary>A running DontForget service. Disposing it leaves the consumer group.</summary>
public sealed class RunningDontForget : IAsyncDisposable
{
    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}

/// <summary>Reads Avro suggestions from the suggestions topic, and emails each one to the Emailer. Not written yet.</summary>
public static class DontForgetApplication
{
    public static Task<RunningDontForget> StartAsync(DontForgetOptions options) =>
        throw new NotImplementedException("DontForget is not written yet.");
}
