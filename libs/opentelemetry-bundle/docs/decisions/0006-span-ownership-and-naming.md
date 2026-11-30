# 0006. Span ownership and naming; application name as attribute prefix

## Context

A queue often carries many kinds of messages, so a `{operation} {destination}` span name says little. Contrib
auto-symfony names Messenger spans by message class. A service may wrap every event in one class and route it by
a field.

## Decision

1. Never rename a span that contrib or another library owns. Only add attributes to it.
2. When a name per kind is wanted, create our own span at the level where the kind selects the code path.
3. Only known values become span names: set the name after the lookup, never from raw input.
4. Custom attributes use the application name (`app_name`) as the prefix, never a semantic-convention namespace.
   The container build checks `app_name` against the namespaces of the installed `open-telemetry/sem-conv`.

## Why

- A renamed contrib span depends on the order of hooks and changes under dashboards without notice.
- Span names must have few distinct values. A name taken from raw input has no bound.
- For attributes that are used only inside the organisation, and where no own process prevents name clashes, the
  semantic conventions recommend the application name as the prefix. For names that may be used outside the company
  they recommend a reverse domain name instead. They advise against a semantic-convention namespace as the prefix:
  [naming](https://github.com/open-telemetry/semantic-conventions/blob/main/docs/general/naming.md#recommendations-for-application-developers).
- Reading the namespaces from the installed package follows updates of the conventions without manual upkeep.

## Alternatives rejected

- **`updateName()` on contrib spans:** breaks rule 1.
- **A fixed list of reserved namespaces:** it goes stale. It is only a fallback if the namespaces cannot be read
  from the package, and that needs a new decision.
- **A company-wide or reverse-domain prefix:** the attributes are used only inside the company, and such a prefix
  does not say which application owns the attribute.

## Date

2026-11-30
