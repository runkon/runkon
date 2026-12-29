# Ready check rules

These add reasons to hold a ticket, on top of the shared criteria.

- **Interfaces.** This rule applies to a ticket that adds or changes something others rely on: an
  API route or live event, the workflow language, a line a script prints for the engine, or a
  public type, trait or function that hosts use.
  The rules are in conductor-ai's guide, which runkon shares. Read it with
  `gh api -H 'Accept: application/vnd.github.raw' repos/devinrosen/conductor-ai/contents/docs/interfaces.md`.
  If it can't be read, say so in the note and check only that the interface is shown.
  - **Holds the ticket:** the new or changed interface isn't shown, as the guide's table *Before
    work starts* asks. The question names the interface and what is missing, for example "Show the
    JSON of a pool's size with a limit and without one."
  - **Holds the ticket:** what it shows breaks rule 2, 3, 4, 5, 7 or 8 of the guide, and the ticket
    doesn't name the rule and say why. The question names the rule and suggests a better shape.
  - **Holds the ticket:** the owner has to approve it and hasn't. That is a new route or live
    event, a change that breaks a host or a client, or an exception to a rule. A new public type,
    and a new field on something that exists, are only shown. It is approved when the issue has
    the label `design-approved` and `devinrosen` was the last to add it (`actor.login` of the
    latest `labeled` event in
    `gh api --paginate repos/runkon/runkon/issues/<n>/events`). The question is "Add the
    design-approved label once you agree with the interface."
  - **Only goes into the note, never holds the ticket:** the other rules of the guide.
  - **Not held for this rule:** a fix that makes an interface do what its docs already say, a
    change of wording in a message or help text, and a ticket that leaves an existing interface as
    it is, even one that breaks a rule.
