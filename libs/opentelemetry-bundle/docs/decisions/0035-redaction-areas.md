# 0035. The redaction switch turns areas of rules on and off

## Context

Record [0027](0027-redaction-rules.md) made `KBC_OTEL_REDACTION` one switch, for local debugging only: `on` applied
every rule, `off` none, and `off` logged a warning in each process. A deployment that masks some kinds of secrets in
its collector, or that needs the real URLs or error texts of its own spans, had no supported setting between the two.
This record replaces the part of record 0027 about the switch. The rules themselves stay as record 0027 has them.

## Decision

`KBC_OTEL_REDACTION` is a **production setting**. Its value is one of:

- `on`, the default: every area;
- `off`: no area. The exporters hand the spans on as they are, as before;
- a comma separated list of areas, such as `sql` or `sql,url`: those areas only.

Each rule of record 0027 belongs to exactly one area:

| Area | Rules of record 0027 |
|---|---|
| `url` | CLIENT, SERVER, INTERNAL and CONSUMER spans: the URL without user info and secret query values, an absolute URL without a valid host replaced, and no `url.fragment` (record [0053](0053-client-spans-keep-the-url-path.md)). Any URL in a text. URLs in the values of trace state members |
| `error` | CLIENT spans that are not database spans: `exception.message` and the status description replaced by `[redacted]`, and every message removed from `exception.stacktrace` |
| `header` | the secret `http.request.header.*` and `http.response.header.*` attributes |
| `sql` | `db.query.parameter.*`; the literals and comments of `db.query.text` and `db.statement`, with the limit of 32768 bytes and the statement with a backslash; the database echoes in the status description and the exception texts (`near '…'`, `Duplicate entry`, `Incorrect … value`, `Truncated incorrect … value`, `Key (…)=(…)`, `, query was: `, `with params `); the other quoted texts of database spans |
| `token` | Keboola tokens in any text of a span, of the resource and of the trace state, and the trace state member with a token in its key. Record [0042](0042-image-tags-in-resource-attributes-are-no-tokens.md) lists the resource keys where classic and Manage tokens are not searched for |
| `process` | `process.command_args`, `process.command_line`, and `process.command` outside the command line, on the resource |

- The value of a rule whose area is off is a text like any other, so the areas that are on still apply to it. With
  `token` on and `url` off, a token in `url.full` is replaced. With `sql` off, a statement is a text: its URLs and
  tokens are redacted when their areas are on. With `error` off, the error texts of an HTTP client span get the rules
  of the error texts of other spans: the database echoes, URLs and tokens.
- With `sql` on, a statement gets the SQL rule and then the token rule, and no URL rule, as in release 0.1.2 with
  `on`. A URL in a name, such as a backticked or double quoted one, stays, and so does a classic or Manage token
  outside quotes, whose leading number the SQL rule turns into `?`. With `sql` off, the URL and token rules apply to
  the whole statement. So adding `sql` to a list with `url` or `token` can export these two cases, which that list
  alone masks.
- While at least one area is on, a span that cannot be processed is dropped, and a text that cannot be processed is
  replaced by `[redacted]`. This belongs to no area.
- Case and white space around the items are ignored, and so are empty items. `true`, `1` and `yes` are the same as
  `on`, and `false`, `0` and `no` the same as `off`, as for the other switches of the package (record
  [0028](0028-package-owns-its-otel-defaults.md)).
- An unknown value, an unknown area, `on` or `off` (or one of their synonyms) inside a list, and a list without any
  area, such as `,`, turn **every area on**. So does an empty value in php.ini, which is what php.ini makes of an
  unquoted `off`. The package then logs one warning when it builds the exporter, once for each process, or for each
  request under a web server that does not keep PHP state between requests. The warning lists the areas and does
  not repeat the value.
- `off` and a list log nothing.
- An empty value in the environment counts as unset: every area, no warning, and a value in php.ini then applies.
- The value is read once, when Composer loads the package. A `.env` file that loads later and `putenv()` do not
  count, as record 0028 describes, so a `.env` line cannot reduce redaction while the canary tests pass.
- The canary helper of record [0032](0032-seeded-canary-test-case.md) starts its processes with `on` and drops an
  inherited value. The SDK reads the environment before php.ini, so a value in php.ini or given with `-d` does not
  count there either. Configuration resolvers that a package registers through the service loader of the SDK come
  before the environment, so such a resolver that returns a value for `KBC_OTEL_REDACTION` wins.

## Why

- A deployment that masks in its collector can turn the areas that the collector covers off and keep the others.
- A team that needs the real URLs or error texts in its traces can turn that one area off, and keep the others,
  instead of `off`.
- A typo must never reduce masking: an unknown value gives every area, and says so.
- The warning for `off` was written in each process, or in each request under a web server. As a supported setting,
  `off` must not fill the logs of a deployment.
- The areas follow what a collector or an operator can tell apart: URLs, error texts, headers, SQL, tokens, the
  command of the process.
- `on` gives the same export as before, byte for byte: a test compares the export of spans with a secret for every
  rule with the export of release 0.1.2. Record 0053 changes the URL attributes of that export.

Costs and limits:

- The canary helper no longer finds the warning for `off` in the logs, as there is none. Its forced `on` is the only
  guard: code of a service that changes the environment before Composer loads, such as a `putenv()` before
  `vendor/autoload.php`, can still reduce redaction in a canary test. So can a test that starts a server itself and
  replaces the `on` of `telemetryEnvironment()` with a list: its canaries of the areas that are off are then found,
  but nothing reports the areas that it turned off. So can a configuration resolver of another package, as above.
- The canary tests of a service run with `on`. They do not test a list that the deployment sets, nor what masks the
  rest outside the process.
- A deployment that turns an area off exports what the rules of that area would remove. What it does with that is
  its decision. Whatever masks it outside the process has to cover every place where those rules apply, not only
  the attributes of spans and events. With only `sql`, for example, these leave the process as they are: the
  resource attributes `process.command`, which holds the query string of the request under a web server,
  `process.command_args` and `process.command_line`; the trace state of the span, of its parent and of its links;
  header values; Keboola tokens anywhere; the paths and queries of the URLs of outgoing calls; and their error texts,
  which can hold excerpts of response bodies.
- CPU time: with `on`, checking the areas adds about 3 % to a span, 16.9 instead of 16.4 µs for the spans of the
  area test on PHP 8.2 on the test host, without JIT. The areas are flags computed once. With `sql` alone, such a span
  takes about 8 µs.
- A list names the areas that are on. An area that a later release adds is off in a deployment with a list until
  the list names it. A new rule in an existing area applies at once.

## Alternatives rejected

- **A switch per rule:** too many names, and most rules make sense only together, such as the parts of the URL rule.
- **Keeping `off` for local debugging only:** the setting is needed in deployments, and a warning in each process
  would fill their logs.
- **Treating an empty list as `off`:** a value with only commas would then turn redaction off.

## Date

2026-12-03
