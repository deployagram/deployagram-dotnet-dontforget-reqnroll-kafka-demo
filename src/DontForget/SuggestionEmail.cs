namespace DontForget;

/// <summary>The email request DontForget sends to the Emailer.</summary>
public sealed record EmailRequest(string Email, string Subject, string Body);

/// <summary>Builds the email for a suggestion read from the topic.</summary>
public static class SuggestionEmail
{
    public const string Subject = "Don't forget to check this out!";

    public static EmailRequest For(string email, string name, string edition, string format, IEnumerable<string> authors) =>
        new EmailRequest(
            email,
            Subject,
            $"We think you've recently considered {name} ({Surnames(authors)}). The {edition} edition is available in {format}!");

    /// <summary>The first word of each author's name, joined with commas: "Fowler Martin" becomes "Fowler".</summary>
    public static string Surnames(IEnumerable<string> authors) =>
        string.Join(", ", authors.Select(author =>
        {
            var parts = author.Trim().Split(new[] { ' ', '\t' }, StringSplitOptions.RemoveEmptyEntries);
            return parts.Length > 0 ? parts[0] : string.Empty;
        }));
}
