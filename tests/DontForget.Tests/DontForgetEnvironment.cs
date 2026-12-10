namespace DontForget.Tests;

/// <summary>Settings shared by the tests: the topic DontForget reads, and the Emailer it calls.</summary>
internal static class DontForgetEnvironment
{
    /// <summary>The cross-org topic. ":" is not legal in a Kafka topic name, so "__COLON__" stands in for it.</summary>
    public const string Topic = "ORG_ctm_01m1j08sx96792d2tysabvyadp__COLON__SuppliedSuggestionsTopic";
    public const string EmailerBaseUrl = "http://localhost:9001";
    public const string EmailPath = "/Emailer/email";
    public const string Email = "vitest@nodejs.com";
}
