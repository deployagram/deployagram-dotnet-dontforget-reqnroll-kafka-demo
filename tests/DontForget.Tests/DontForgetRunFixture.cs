using Deployagram.Reqnroll;

namespace DontForget.Tests;

/// <summary>The test run's Deployagram environment and Kafka stack.</summary>
public sealed class DontForgetRunFixture : KafkaRunFixture<KafkaFixture>
{
    public DontForgetRunFixture() : base(() => new KafkaFixture()) { }
}
