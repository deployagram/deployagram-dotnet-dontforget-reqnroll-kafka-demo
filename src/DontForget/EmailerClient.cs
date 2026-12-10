using System.Net;
using System.Net.Http.Json;

namespace DontForget;

/// <summary>Thrown when the Emailer does not accept an email.</summary>
public sealed class EmailerException(int status) : Exception($"Emailer responded with HTTP {status}")
{
    public int Status { get; } = status;
}

/// <summary>POST /Emailer/email: sends the email request to the Emailer as JSON.</summary>
public sealed class EmailerClient(HttpClient http, Uri baseUrl)
{
    public const string EmailPath = "/Emailer/email";

    public async Task SendAsync(EmailRequest email, CancellationToken cancellationToken = default)
    {
        using var request = new HttpRequestMessage(HttpMethod.Post, new Uri(baseUrl, EmailPath))
        {
            Content = JsonContent.Create(email),
        };
        request.Headers.Accept.Add(new System.Net.Http.Headers.MediaTypeWithQualityHeaderValue("application/json"));
        using var response = await http.SendAsync(request, cancellationToken);
        if (!response.IsSuccessStatusCode)
        {
            throw new EmailerException((int)response.StatusCode);
        }
    }
}
