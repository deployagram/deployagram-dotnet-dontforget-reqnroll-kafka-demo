# .NET DontForget Demo (Reqnroll, Confluent.Kafka, MockHttp, Testcontainers)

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

## Run the tests

Docker must be running. The tests start Kafka and a Schema Registry in Docker, and stop them at the end.

```bash
dotnet build
dotnet test
```

If Testcontainers cannot find Docker (on macOS with Docker Desktop, for example), set `DOCKER_HOST` to the socket that
`docker context inspect` reports.
