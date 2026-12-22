# 0027. Secrets are removed from spans before export

## Context

Instrumentations record full URLs, full SQL statements and exception messages. These hold passwords, tokens and
other values. The package cannot rely on each instrumentation, application or collector to remove them.

## Decision

The span exporters `otlp`, `console` and `otlp/stdout` of the package redact every span before it is encoded. This
is a permanent part of the package. A span that cannot be processed is dropped, and a text that cannot be processed
is replaced by `[redacted]`.

**One switch, for local debugging only:** `KBC_OTEL_REDACTION` (`on` by default, the forms of
record [0028](0028-package-owns-its-otel-defaults.md)) turns it off. It is read once, when Composer loads the package. A
`.env` file that loads later, and `putenv()`, do not count: the SDK builds its exporter on first use, after Symfony
Dotenv has filled `$_SERVER`, so a `.env` line could otherwise turn redaction off in a deployment while the canary
tests pass. Off, the three exporters hand the spans on as they are: no span rule, no resource rule, no trace state
rule. Nothing else changes. The package then logs a warning when it builds the exporter, once for each process or each
request, "redaction is off: secrets in URLs, SQL, headers and error messages are exported". It is a log of
OpenTelemetry, so `OTEL_LOG_LEVEL=error` and `OTEL_PHP_LOG_DESTINATION=none` hide it. An invalid value warns and
leaves redaction on. The canary helper of the package starts its processes with the switch on and drops an inherited
value, and `assertNoCanaryExported()` fails when a collected log holds the warning, so a test of a service cannot pass
with redaction off.

Record [0035](0035-redaction-areas.md) replaces this switch: `KBC_OTEL_REDACTION` is a production setting that turns
areas of the rules below on and off, without the warning. Each rule belongs to one area, which that record lists.

"Text" means the span name, the status description, event names, and the string values of span, event and link
attributes, arrays included.

What a service writes into a span itself, such as its span names and attributes, and the headers that it tells an
instrumentation to record by their names, are **the responsibility of the service**. The rules below find some secrets
there, not all of them.

### URLs and HTTP

Record [0053](0053-client-spans-keep-the-url-path.md) replaces the URL rules that this record had for CLIENT spans, and
adds the rules for `url.fragment`, for the user info of a URL inside the URL and for a URL without a valid host.

| Where | What | Rule |
|---|---|---|
| CLIENT, SERVER, INTERNAL and CONSUMER spans | `url.full`, `url.query`, `http.url`, `url.original`, `http.target` | the path stays; user info is removed, also of a URL inside the URL; values of secret query keys are replaced; a URL inside a value is reduced; an absolute URL without a valid host is replaced |
| CLIENT, SERVER, INTERNAL and CONSUMER spans | `url.fragment` | removed |
| CLIENT spans, except database ones | `exception.message`, status description | replaced by `[redacted]`; `exception.type` stays |
| CLIENT spans, except database ones | `exception.stacktrace` | class names and frames stay, every message is removed |
| All spans | any URL in a text | scheme, host and port only |
| All spans | `http.request.header.*`, `http.response.header.*` whose name contains `auth`, `cookie`, `credential`, `jwt`, `passw`, `pwd`, `token`, `secret`, `apikey` or `signature`, or names a key or a session (`-` and `_` ignored) | replaced |
| All spans | Keboola tokens in a text (shapes below) | replaced |
| Resource | `process.command_args`, `process.command_line`; `process.command` outside the command line | removed |
| Resource | Keboola tokens in a text (shapes below) | replaced |
| The trace state of a span, of its parent and of its links | Keboola tokens and URLs in the value of a member | the rules for a text; a member with a token in its key is removed |

A **Keboola token** is one of these shapes. A text can hold any number of them, and the rule replaces each match:

- a prefixed token: `kbc_`, one to eight lower case letters, `_`, then letters, digits, `_` or `-`, such as
  `kbc_at_…` and `kbc_pat_…`;
- a classic Storage API token: digits, `-`, digits, `-`, then 40 letters or digits;
- a Manage API token: digits, `-`, then 40 letters or digits.

The classic and Manage shapes start where no letter or digit comes before and end where no letter or digit follows,
so a hash, an identifier or a longer run of letters and digits is not a token. A UUID, a date, a version, two or three
numbers joined by dashes, a git SHA alone, a Kubernetes pod name and a trace id are no token. A 40-character hash that
follows one or two numbers and dashes has the shape of a token and is replaced. A token of another shape, and a
secret without a shape, are not found.

The trace state comes from outside: a caller, a message or an environment variable writes it. Only the exported copy
changes. What the process sends on stays as it came. When a changed member is no longer valid, the SDK drops the
whole exported trace state.

A secret query key contains `passw`, `secret`, `token`, `authorization`, `signature`, `verifier`, `credential` or
`apikey`, `assertion` or `samlresponse`, or is one of `auth`, `authcode`, `code`, `devicecode`, `jwt`, `otp`, `pass`,
`pwd`, `sig`, `state`, `ticket`, `usercode`, or names a key or a session. A name of a key or a session ends in
`key`, `keyid`, `session`, `sessionid` or `sessid`, or is `sid`. Case, `-` and `_` are ignored. A query value that
holds `?`, `#` or `&` after one decoding is treated as a nested relative URL: it is redacted the same way and
replaces the value only if it changed. Only three levels of nesting are looked into, and every pair of a chain, such as
the `b=c=d` in `a=b=c=d`, is one level: a pair on the fourth level stays as it is. Each extra `=` in a chain uses one
of the three levels and decodes the rest of the value once more, so a value is decoded once only if it has no chain. A
value that is encoded more times than that stays as it is. The pairs of a URL start at its first `?` or `#`: a pair in
a path, such as `/a&token=x/b`, is not a query. A key is split at `?`, and a word before a `?` counts as a key, unless
the value starts with `/`. The text rule stops at a space or a quote, so the end of a secret that holds one can stay
when the inner URL is not encoded on its own level.

### SQL and database errors

A **database span** is a CLIENT span of the scope `io.opentelemetry.contrib.php.pdo` or with `db.system.name`.

| Where | What | Rule |
|---|---|---|
| All spans | `db.query.parameter.*` | replaced |
| All spans | `db.query.text`, `db.statement` | every literal becomes `?`: strings with their prefixes, double quoted strings, dollar quoted strings, hex and binary numbers, numbers outside identifiers, `TRUE`, `FALSE` |
| All spans | the same | the text of comments becomes `?`; `IN (?, ?, …)` becomes `IN (?)`; `VALUES (?, ?)` is not changed |
| All spans | status description, `exception.message`, `exception.stacktrace` | `near '…' at line N`, `Duplicate entry '…' for key`, `Incorrect … value: '…'`, `Truncated incorrect … value: '…'` and `Key (…)=(…)` lose the value; everything after a `, query was: ` suffix, as some database layers add, or after `with params ` becomes `?` |
| Database spans | the same | every other quoted text becomes `'?'` |

- Double quoted texts are kept as names, and `#` is not read as a comment, only for `postgresql`, `sqlite`, `mssql`
  or `microsoft.sql_server`, `oracle` or `oracle.db`, and `db2` or `ibm.db2`.
- When the system is missing or not listed, the statement may be MySQL, so both are treated as in MySQL. A statement
  of such a system that holds a backslash is replaced whole, because there is no telling where its strings end.
- The statement is read once, from left to right, so a quote inside a string, a comment or a name does not start
  another string. An unterminated string or comment ends with the statement.
- A statement longer than 32768 bytes is cut there before it is read, and ends with ` [cut]`. A literal that is cut
  in two is replaced.
- Database spans are exempt from the `[redacted]` rule of CLIENT spans, so the SQLSTATE, the error code and the text
  of a deadlock or lock wait stay.

## Why

Local harnesses with auto-guzzle 1.5.x, auto-symfony 1.7.x, auto-pdo 0.6.0, sdk 1.17.0 and 1.18.0, MySQL 8.4:

- Guzzle and Symfony HttpClient spans carried the paths and query strings of URLs, Guzzle spans also the user
  info. Guzzle repeats the URL and an excerpt of the response body in its exception message, and the stack trace of
  the SDK repeats the message, also of every previous exception.
- The instrumentation passes the exception on, so the same text reaches the SERVER or CONSUMER span.
- MySQL repeats bound values in its errors (`Duplicate entry`; and in strict mode `Incorrect integer value` and
  `Truncated incorrect DOUBLE value`, for example for a token passed where an id is expected, seen against MySQL
  8.0), and the statement after a syntax error (`near`).
- Replacing only single quoted strings left double quoted strings, numbers, hex values and these echoes.
- auto-pdo sets no `db.system.name` on the fetch span of a statement that `PDO::query()` returned, while it can copy
  the SQL onto that span.
- Spans recorded from MySQL with both database instrumentations held 15 planted secrets in 336 of 2210 spans. None
  was left after these rules.
- The canary run of the library (record [0032](0032-seeded-canary-test-case.md)) plants secrets in every run mode, on
  MySQL 8.0, and lists each limit below that it plants as a known leak that must still happen.
- In a web request, the SDK reports `argv[0]` as `process.command`, which holds the query string when PHP has
  `register_argc_argv` on (its default without a `php.ini`). Seen with the built-in web server, mod_php and
  FrankenPHP 1.14.0.

Costs:

- CPU time in the process that exports. Redacting a 337 byte `SELECT` of an ORM took 8.6 µs on PHP 8.4 and 9.3 µs
  on 8.2 in an independent run on the test host without JIT; other runs there gave 8 to 12 µs. Most of the time is
  saved by not calling PHP code for every word of a statement (about 90 µs with such a call). PHP code is still
  called for every literal. Because of the limit, a 1 MB statement takes about 4 to 7 ms when it is mostly words or
  long strings, and up to about 20 ms for a statement made of literals; without the limit, 1 MB took about 450 ms.
  An HTTP client span took about 9 µs in an independent run.
- A statement over the limit loses its end.
- A client span of an HTTP call has no error text: neither the exception message nor the status description, and the
  stack trace keeps no message of any exception in the chain. A reason such as "timed out after N ms" of a previous
  exception is lost. The exception type, the response status code and the frames stay.
- Every CLIENT span that is not a database span is treated as HTTP. In the supported set, such spans come from
  auto-guzzle (also under SDKs built on Guzzle, such as the AWS SDK) and from the HttpClient part of auto-symfony
  (also under the Elasticsearch client). Messenger spans are PRODUCER and CONSUMER spans. The set has no gRPC,
  Redis or queue client instrumentation. A CLIENT span of an application or of another instrumentation keeps its
  attributes without URLs, but also loses the exception message and the status description.
- A URL in a text loses its path, also a link to documentation.
- Names that only end like a key, such as `sort_key` or `idempotency-key`, are replaced too.
- SQL loses detail: column lengths and limits become `?`, comments are emptied, and an unknown system loses its
  double quoted names.
- Error texts of database spans lose table and key names.
- After `near '` in a MySQL syntax error that is cut off, or after one of the two markers, the rest of the text is
  lost, stack trace included.

## What is not covered

- Secrets in exception text that are not URLs, tokens or one of the echoes above. For example, the response body
  excerpt of a Guzzle exception stays on SERVER, INTERNAL and CONSUMER spans.
- Secrets that are neither URLs nor tokens in span names, and in the attributes that an application sets, also with
  `Spans::traceMethod()` and `#[SpanAttribute]` (record [0011](0011-method-tracing.md)).
- The values of headers that a service tells an instrumentation to record, when their names are not listed above.
- `user_agent.original`, the `User-Agent` header, which the HTTP instrumentations record for received and for sent
  requests.
- Other secrets in the values of the trace state.
- Mail addresses in errors of mailers.
- Other database echoes, such as the PostgreSQL `LINE n:` excerpt, `Failing row contains (…)` and
  `invalid input syntax …: "…"`. The PostgreSQL rules were not tested against a server.
- Statements that are not SQL, such as those of Redis or MongoDB.
- SQL modes of MySQL that change how a statement is read and are not visible in it. With `NO_BACKSLASH_ESCAPES`, a
  string that ends in a backslash is read as going on, and a later literal can stay. With `ANSI_QUOTES`, double
  quoted names are replaced, which loses detail but no secret.
- Relative and percent encoded URLs in a text, and a URL with white space in its user info.
- Secrets in the path of a received request or an outgoing call, and under query keys not listed above, also in a pair
  after a semicolon (`?a=1;token=…`) and inside a JSON value (`?json={"token":"…"}`).
- The user info of a URL attribute without a scheme (`user:password@host`).
- A password that is not percent encoded breaks the URL. The client can then read it as a path or a query, as Guzzle
  does, and it is exported (record [0053](0053-client-spans-keep-the-url-path.md)).
- Secrets in a query string that is nested in query values more than three levels deep, or encoded more than once.
- Attribute keys, instrumentation scope attributes, and secrets other than tokens in other resource attributes.
- Classic and Manage tokens in the resource keys that hold the name of a build or of a place, which record
  [0042](0042-image-tags-in-resource-attributes-are-no-tokens.md) lists: a build tag has their shape.
- Logs and metrics.
- Span exporters other than `otlp`, `console` and `otlp/stdout`, such as those of other packages.
- The **transaction span** of the SDK is **not supported**: `OTEL_PHP_TRANSACTION_SPAN_ENABLED` for web requests
  (when it is not set, its deprecated alias `OTEL_PHP_EXPERIMENTAL_AUTO_ROOT_SPAN`) and
  `OTEL_PHP_TRANSACTION_SPAN_ENABLED_CLI` for the command line. It makes the SDK build its exporter before the
  package is loaded, so **every span leaves without redaction** (tested with a package installed as a dependency).
  The package logs a warning when one of these switches applies, and when a span is already active while it is
  loaded. It cannot repair this.
- `OTEL_CONFIG_FILE` is **not supported**: file based configuration does not use the factory of the package (not
  tested). The package logs a warning.

## Why the switch exists

Record [0035](0035-redaction-areas.md) replaces these reasons.

- A developer who looks for a bug in a trace needs the real URL, statement or message. The alternative is a patched
  copy of the package, which is how redaction ends up off by accident.
- It is a setting of the environment like the breaker, read in the SDK layer when Composer loads the package, so it
  works in every run mode and needs no container.
- It must not be quiet: the warning says what leaves the service, and the README says it is not for deployments.
  The package cannot tell a laptop from a deployment, so it does not try to.
- The canary tests exist to prove that redaction works. A switch that could turn it off in them would let a test pass
  for the wrong reason, so the helper forces it on.

## Alternatives rejected

- **A configuration setting of the bundle:** the exporter is built by the SDK, before and without the container.
  Plain scripts have no container.
- **No switch:** see above.
- **Redaction in the collector only:** the secret has then already left the service.
- **Redaction per service:** each service would have to find the same cases.
- **One regular expression after the other over a statement:** a quote of one kind inside a string of another kind
  moves the borders of the strings, and a literal stays.
- **Keeping the paths of URLs in text:** some providers put secrets into the path.
- **Readable messages on HTTP client spans:** they carry response bodies.

## Date

2026-11-30
