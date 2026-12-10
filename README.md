# .NET DontForget Demo (Reqnroll, Confluent.Kafka, MockHttp, Testcontainers, Deployagram)

A minimal .NET 10 service, and a service test suite written with Reqnroll. DontForget reads suggestions from a Kafka topic
that another organisation publishes to, and emails each reader through the Emailer. It is the .NET port of the
DontForget demos.

## What it does

* It reads Avro messages from `ORG_ctm_01m1j08sx96792d2tysabvyadp__COLON__SuppliedSuggestionsTopic`. Kafka does not allow
  `:` in a topic name, so the topic name uses `__COLON__` in its place. The schema is `schemas/dont_forget_message.avsc`,
  and the consumer starts from the earliest message.
* For each message it posts an email to the Emailer: `POST /Emailer/email` with `Content-Type` and `Accept` set to
  `application/json`, and a body of `{ email, subject, body }`.
* The body names the book and the first word of each author's name, for example "We think you've recently considered
  Refactoring (Fowler, Beck). The 1st edition is available in paperback!"

## Tech

* .NET 10 SDK (pinned in `global.json`)
* Confluent.Kafka and Confluent.SchemaRegistry.Serdes.Avro, with the Avro value deserializer
* Reqnroll for the tests
* MockHttp stubs the Emailer in the tests
* Testcontainers starts Kafka and a Schema Registry in Docker for the tests

## Project layout

```
src/DontForget/                           the application
    DontForget.csproj
    DontForgetApplication.cs              reads suggestions from Kafka and calls the Emailer
    EmailerClient.cs                      calls the Emailer
    Program.cs                            starts the application
    SuggestionEmail.cs                    the email the Emailer sends
schemas/dont_forget_message.avsc          the Avro schema of the message on the topic
tests/DontForget.Tests/
    DontForgetEnvironment.cs              the topic DontForget reads, and the Emailer it calls
    DontForgetRunFixture.cs               starts Deployagram, then Kafka and the Schema Registry, once for the run
    Features/SuggestionProcessing.feature the DontForget scenario, in Gherkin
    KafkaFixture.cs                       starts Kafka and the Schema Registry in Docker
    Steps/SuggestionProcessingSteps.cs    the Reqnroll steps of the DontForget scenario
    TestRun.cs                            holds the run's fixtures, started once and stopped at the end
```

## Run the application

The application needs a Kafka broker, a Schema Registry, and an Emailer to call.

```bash
dotnet run --project src/DontForget
```

It reads `KAFKA_BROKERS` (default `localhost:9092`), `SCHEMA_REGISTRY_URL` (default `http://localhost:8081`) and
`EMAILER_BASE_URL` (default `http://localhost:9001`).

## Deployagram instrumentation

The tests use the `Deployagram.*` packages from the local feed in `nuget.config`. Each call is recorded to the Collector:

| Call | How it is recorded |
|---|---|
| Kafka → DontForget (the consumed message) | `Deployagram.ConfluentKafka` `RecordingConsumer` reports each record before the application handles it |
| DontForget → Emailer (the HTTP call) | `Deployagram.MockHttp` `MockHttpRecorder` records the MockHttp stub's calls as they happen |

* `DontForgetRunFixture` starts the Collector in Kafka runtime mode, then Kafka and the Schema Registry on a Docker
  network, and attaches the Collector to that network. If one Collector is already running, the run uses it, and it must
  be in runtime mode (otherwise the Kafka configuration is refused with HTTP 409).
* There is no Proxy, so the run does not start one. The Emailer is named `ORG_ctm_01m2zttafctbr81r36aem7z8qw:Emailer`.
* The topic is named for Deployagram's cross-org topic, so the Collector records it under the same name.
* `.github/workflows/prod-release.yml` starts a Collector before the build, marks the test run complete (build ID
  `gha-dotnet-DontForget-reqnroll-mockhttp-<run>-<timestamp>`), runs the contract query, flushes the run to Deployagram Cloud,
  runs the contract check, and then pretends to deploy.

## Run the tests

Docker must be running. The tests start Kafka and a Schema Registry in Docker, and stop them at the end. The Deployagram
licence files (`.deployagram` and `.env`) must be in this folder; git ignores both.

```bash
dotnet build
dotnet test
```

If Testcontainers cannot find Docker (on macOS with Docker Desktop, for example), set `DOCKER_HOST` to the socket that
`docker context inspect` reports.

## License Files

You will need to obtain a license to be able to use Deployagram. This can be done through the deployagram.com site.

Put the two licence files in this folder. Git ignores both:

- `.env` with `DEPLOYAGRAM_LICENSE_KEY=<your key>`, and the cloud credentials if the tests use them
- `.deployagram`, the licence file that comes with your key

Without a licence the Collector stops at start-up, and the tests fail.
