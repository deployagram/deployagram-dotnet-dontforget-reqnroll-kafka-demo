Feature: Suggestion processing
  DontForget reads a suggestion from Kafka, and asks the Emailer to send a "don't forget" email about it.

  Scenario: A suggestion arrives on the topic, and the Emailer is called with the email
    Given DontForget is running and the Emailer is mocked
    When a suggestion arrives on the topic
    Then the Emailer is called once with the suggestion email as JSON
