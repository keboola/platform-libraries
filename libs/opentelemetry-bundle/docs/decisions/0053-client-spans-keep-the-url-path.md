# 0053. Client spans keep the path of their URL

## Context

Record [0027](0027-redaction-rules.md) reduced the URL of an outgoing call to its scheme, host and port. A trace then
did not say which endpoint was called: every call to one service looked the same. The OpenTelemetry libraries of
Keboola for Go and for PHP are to have the same rule, on by default, without a switch for each service.

## Decision

The area `url` treats the URL attributes of `CLIENT` spans as those of `SERVER`, `INTERNAL` and `CONSUMER` spans:

| What | Rule |
|---|---|
| `url.full`, `http.url`, `url.original`, `url.query`, `http.target` | the path stays; user info is removed, also of a URL inside the URL; values of secret query keys are replaced; a URL inside a value is reduced |
| an absolute URL in these whose host, with its optional port, is not valid | the whole value is replaced |
| `url.fragment` | removed |
| `url.path` | a text like any other: it stays |

This replaces the URL rules of `CLIENT` spans of record 0027, and their part of the area `url` of record
[0035](0035-redaction-areas.md). The three new rules, for the user info of a URL inside the URL, for a URL without a
valid host and for `url.fragment`, apply to all four kinds. URLs in texts, the error rules of client spans and the
database rules stay, and so do `PRODUCER` spans.

`KBC_OTEL_REDACTION` can turn the area `url` off (record 0035). By default every area is on.

## Why

- The instrumentations of the package that make HTTP client spans record these URLs, on `CLIENT` spans: auto-guzzle
  1.5.1 sets `url.full`, with user info, query and fragment, and `url.path`; the HttpClient instrumentation of
  auto-symfony 1.7.3 sets `url.full`, with the user info of a valid URL replaced. Composer blocks auto-curl and
  auto-psr18 (records [0008](0008-block-auto-curl.md) and [0009](0009-block-auto-psr18.md)).
- The HttpClient instrumentation records a URL before Symfony refuses it, so a URL with a raw `/`, `?` or `#` in its
  password can be exported as it was written. The start of the password then stands where the host belongs, and a host
  check finds it.
- The user info of an inner URL is removed after the secret query values: before them it would take the name of a secret
  key with it, and `?https://password=pa@ss` would show `ss`. The rule stops at `&`, so the pair in
  `?next=https://a.test&email=a@b.cz` stays.
- HTTP does not send a fragment to a server, and no instrumentation of the package sets `url.fragment`, so removing the
  attribute loses nothing. A fragment inside `url.full` stays, with its secret values replaced.

Now exported for an outgoing call, as it already was for a received request:

- a secret in the path, such as that of a webhook URL or a bot token;
- a query value under a key that record 0027 does not list, such as `passphrase`, or `upload_id` of a resumable
  upload. `upload_id` gets no rule by its name, as it is a harmless value in other APIs;
- a pair after a semicolon (`?a=1;token=…`) and a secret inside a JSON value (`?json={"token":"…"}`);
- the user info of a URL without a scheme (`user:password@host`, `//user:password@host`), of a percent encoded URL
  that is no query value, or one encoded twice. Record 0027 replaced a URL without a scheme on `CLIENT` spans;
- a password that is not percent encoded and breaks the URL: the client can read it as a path or a query, and it is
  then exported. Guzzle turns `https://user:/password@host` into `https://user/password@host` before the
  instrumentation sees it, so the host check does not help, and record 0027 hid this on `CLIENT` spans;
- the start of the password in a hand-typed `?https://x-access-token:…==@host/path`.

Costs:

- A canary test (record [0032](0032-seeded-canary-test-case.md)) with a secret in the path of an outgoing call, or
  under a query key that is not listed, now fails. The service moves the canary or lists it as a known leak.
- The URL of an outgoing call is now read pair by pair when it is exported. Measured on PHP 8.2: 2.4 ms for 10 kB of
  query pairs, 200 ms for 1 MB. The time grows with the length, also for a URL full of `://` or `@`.

## Alternatives rejected

- **A setting that each service turns on:** the traces of most services would stay as they are.
- **Turning the area `url` off:** it also exports user info and secret query values.
- **Keeping `url.fragment` and redacting it:** a URL in it needs a rule of its own, for a value that no server gets.
- **A rule for `upload_id`:** see above.
- **Cutting every URL with a raw `@` to its origin:** it catches a password that a client has read as a path, but it
  also cuts the path of good URLs, such as `/users/a@b.cz`. The case needs a password that is not percent encoded in a
  call between the services of a platform.

## Date

2026-12-22
