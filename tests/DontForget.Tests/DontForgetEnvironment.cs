namespace DontForget.Tests;

/// <summary>Settings shared by the tests: the topic DontForget reads, the Emailer it calls, and the names Deployagram records them by.</summary>
internal static class DontForgetEnvironment
{
    /// <summary>The cross-org topic. ":" is not legal in a Kafka topic name, so "__COLON__" stands in for it.</summary>
    public const string Topic = "ORG_ctm_01m1j08sx96792d2tysabvyadp__COLON__SuppliedSuggestionsTopic";
    public const string EmailerBaseUrl = "http://localhost:9001";
    public const string EmailPath = "/Emailer/email";
    public const string Email = "vitest@nodejs.com";

    /// <summary>The Emailer, as DontForget's tests namespace it: ORG_ctm_01m2zttafctbr81r36aem7z8qw:Emailer.</summary>
    public const string EmailerName = "ORG_ctm_01m2zttafctbr81r36aem7z8qw:Emailer";
    public const string CallerName = "DontForget";
}
