using System.Net;
using System.Text.Json;
using Avro;
using Avro.Generic;
using Confluent.Kafka;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;
using Deployagram.ConfluentKafka;
using Deployagram.LoggerClient;
using Deployagram.MockHttp;
using Deployagram.Reqnroll;
using Reqnroll;
using RichardSzalay.MockHttp;
using Xunit;

namespace DontForget.Tests.Steps;

[Binding]
public sealed class SuggestionProcessingSteps
{
    private static readonly string ExpectedEmailJson = """{"email":"vitest@nodejs.com","subject":"Don't forget to check this out!","body":"We think you've recently considered Refactoring (Fowler, Beck). The 1st edition is available in paperback!"}""";

    private readonly MockHttpMessageHandler emailer = new();
    private readonly List<string> bodies = new();
    private MockedRequest? emailerCall;
    private IAsyncDisposable? application;
    private RecordingConsumer? consumerRecorder;

    // Given: DontForget is running, and the Emailer that it calls is mocked to accept the email.
    [Given("DontForget is running and the Emailer is mocked")]
    public async Task GivenDontForgetIsRunningAndTheEmailerIsMocked()
    {
        var logger = TestRun.Run.Logger!;
        emailerCall = emailer.When(HttpMethod.Post, DontForgetEnvironment.EmailerBaseUrl + DontForgetEnvironment.EmailPath)
            .With(request =>
            {
                bodies.Add(request.Content!.ReadAsStringAsync().GetAwaiter().GetResult());
                return true;
            })
            .Respond(HttpStatusCode.NoContent);

        // Each record is reported to the Collector before DontForget handles it, and each Emailer call as it is made.
        consumerRecorder = new RecordingConsumer(logger, DontForgetEnvironment.CallerName);
        var emailerRecorder = new MockHttpRecorder(logger, DontForgetEnvironment.CallerName, DontForgetEnvironment.EmailerName, DontForgetEnvironment.EmailerBaseUrl, emailer);

        application = await DontForgetApplication.StartAsync(new DontForgetOptions
        {
            KafkaBrokers = TestRun.Run.Kafka.BootstrapServers,
            SchemaRegistryUrl = TestRun.Run.Kafka.SchemaRegistryUrl,
            EmailerBaseUrl = new Uri(DontForgetEnvironment.EmailerBaseUrl),
            Http = new HttpClient(emailerRecorder),
            BeforeEachMessage = result => consumerRecorder.RecordAsync(result),
        });
    }

    // When: a suggestion arrives on the topic, as Avro, written with the registered schema.
    [When("a suggestion arrives on the topic")]
    public async Task WhenASuggestionArrivesOnTheTopic()
    {
        var kafka = TestRun.Run.Kafka;
        var registry = new CachedSchemaRegistryClient(new SchemaRegistryConfig { Url = kafka.SchemaRegistryUrl });
        var schema = (RecordSchema)Avro.Schema.Parse(File.ReadAllText(Path.Combine(AppContext.BaseDirectory, "schemas", "dont_forget_message.avsc")));
        var suggestion = new GenericRecord((RecordSchema)schema.Fields.Single(f => f.Name == "suggestion").Schema);
        suggestion.Add("name", "Refactoring");
        suggestion.Add("edition", "1st");
        suggestion.Add("format", "paperback");
        suggestion.Add("authors", new object[] { "Fowler Martin", "Beck Kent" });
        var value = new GenericRecord(schema);
        value.Add("email", DontForgetEnvironment.Email);
        value.Add("suggestion", suggestion);

        using var producer = new ProducerBuilder<string, GenericRecord>(new ProducerConfig { BootstrapServers = kafka.BootstrapServers })
            .SetValueSerializer(new AvroSerializer<GenericRecord>(registry))
            .Build();
        await producer.ProduceAsync(DontForgetEnvironment.Topic, new Message<string, GenericRecord> { Key = DontForgetEnvironment.Email, Value = value });
    }

    // Then: the Emailer is called once, with the email as JSON.
    [Then("the Emailer is called once with the suggestion email as JSON")]
    public async Task ThenTheEmailerIsCalledOnceWithTheSuggestionEmailAsJson()
    {
        var deadline = DateTime.UtcNow.AddSeconds(15);
        while (emailer.GetMatchCount(emailerCall!) < 1 && DateTime.UtcNow < deadline)
        {
            await Task.Delay(100);
        }
        Assert.Equal(1, emailer.GetMatchCount(emailerCall!));
        Assert.Single(bodies);
        var expected = JsonSerializer.Deserialize<Dictionary<string, string>>(ExpectedEmailJson);
        var actual = JsonSerializer.Deserialize<Dictionary<string, string>>(bodies[0]);
        Assert.Equal(expected!.Count, actual!.Count);
        foreach (var pair in expected)
        {
            Assert.Equal(pair.Value, actual[pair.Key]);
        }
    }

    // Stops DontForget, so that its last records are recorded, then marks the scenario's end on the Collector.
    [AfterScenario]
    public async Task FinishScenarioAsync(ScenarioContext scenario, FeatureContext feature)
    {
        if (application != null)
        {
            await application.DisposeAsync();
        }
        await DeployagramTestMarks.MarkEndAsync(feature.FeatureInfo.Title + "." + scenario.ScenarioInfo.Title);
    }
}
