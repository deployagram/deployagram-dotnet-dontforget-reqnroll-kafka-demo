using Reqnroll;

namespace DontForget.Tests;

/// <summary>Starts Kafka and the Schema Registry once for the test run, and stops them at the end.</summary>
[Binding]
public static class TestRun
{
    public static KafkaFixture Kafka { get; } = new KafkaFixture();

    [BeforeTestRun]
    public static Task StartAsync() => Kafka.InitializeAsync();

    [AfterTestRun]
    public static Task StopAsync() => Kafka.DisposeAsync();
}
