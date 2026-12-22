<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Canary;

use Keboola\OpenTelemetryBundle\Testing\SeededCanaryTestCase;
use Keboola\OpenTelemetryBundle\Tests\Support\Collector;
use Keboola\OpenTelemetryBundle\Tests\Support\WebServer;
use Symfony\Component\Filesystem\Filesystem;

/**
 * The canary run of one run mode: the scenario of Scenario on a real MySQL, with a canary in every place. Every
 * canary must be absent from what is exported, except the known leaks, which must be there: they prove that the
 * place was recorded, and they fail when a limit goes away.
 */
abstract class CanaryRunTestCase extends SeededCanaryTestCase
{
    protected const ROOT_ERROR = 'Import from http://%s with [redacted] [redacted] [redacted] failed for %s';

    /** What a prefixed token, a classic token and a Manage token become, with spaces between them. */
    protected const REDACTED_TOKENS = '[redacted] [redacted] [redacted]';

    /** Places of the scenario that are exported, by their canary, with the record that documents the limit. */
    private const SCENARIO_KNOWN_LEAKS = [
        'out.header.plain' => 'record 0027: headers whose name says no secret',
        'response.header.plain' => 'record 0027: headers whose name says no secret',
        'out.useragent' => 'record 0027: the user agent',
        'out.path' => 'record 0053: a secret in the path of an outgoing call',
        'client.path' => 'record 0053: a secret in the path of an outgoing call',
        'unreachable.path' => 'record 0053: a secret in the path of an outgoing call',
        'response.body' => 'record 0027: the response body excerpt of a Guzzle exception on other than client spans',
        'db.other' => 'record 0027: database errors other than those listed',
        'attribute.plain' => 'record 0011: a secret in #[SpanAttribute] that is neither in a URL nor a token',
        'name.plain' => 'record 0027: plain secrets in span names',
        'traced.plain' => 'record 0027: plain secrets in the attributes of an application',
        'exception.plain' => 'record 0027: secrets in exception text that are not URLs, tokens or database echoes',
        'resource.plain' => 'record 0027: secrets other than tokens in resource attributes',
        'resource.name.classic' => 'record 0042: a classic or Manage token in a resource key that holds a name',
        'resource.name.manage' => 'record 0042: a classic or Manage token in a resource key that holds a name',
    ];

    private const URL_CANARIES = [
        'out', 'wrapped', 'client', 'unreachable', 'attribute', 'name', 'traced', 'exception', 'event', 'link',
    ];

    private const SINGLE_CANARIES = [
        'out.header.authorization', 'out.header.cookie', 'out.header.token', 'out.header.apikey',
        'out.header.plain', 'out.useragent',
        'response.header.cookie', 'response.header.token', 'response.header.plain', 'response.body',
        'sql.single', 'sql.double', 'sql.comment', 'sql.line_comment', 'sql.prepared', 'sql.parameter',
        'db.password', 'db.duplicate', 'db.syntax', 'db.integer', 'db.truncated', 'db.other', 'db.final',
        'echo.syntax', 'echo.integer', 'echo.truncated',
        'attribute.sql', 'attribute.plain', 'name.plain',
        'traced.sql', 'traced.plain', 'exception.plain',
        'log.message', 'log.context', 'resource.plain', 'client.body',
    ];

    private const TOKEN_PLACES = ['attribute', 'name', 'traced', 'exception', 'resource', 'event', 'resource.name'];

    /** @var array<string, string> */
    private array $planted = [];
    private ?WebServer $target = null;
    protected string $appDirectory = '';

    protected function setUp(): void
    {
        parent::setUp();
        $this->planted = [];
        foreach (self::URL_CANARIES as $place) {
            $this->plant($place . '.userinfo', $place . '.path', $place . '.query');
        }
        $this->plant(...self::SINGLE_CANARIES);
        $this->plantTokens(...self::TOKEN_PLACES);
        $this->planted['sql.hex'] = $this->watchSecret('sql.hex', bin2hex(random_bytes(12)));
        $this->planted['sql.number'] = $this->watchSecret('sql.number', (string) random_int(10 ** 14, 10 ** 15 - 1));

        $this->appDirectory = sys_get_temp_dir() . '/canary-' . bin2hex(random_bytes(6));
        $filesystem = new Filesystem();
        $filesystem->mkdir($this->appDirectory);
        // PHP behind a web server runs as another user
        $filesystem->chmod($this->appDirectory, 0777);
    }

    protected function tearDown(): void
    {
        $this->target = null;
        // a web server leaves files of its own user, which the tests, as root, can remove
        (new Filesystem())->remove($this->appDirectory);
        parent::tearDown();
    }

    final protected function plant(string ...$labels): void
    {
        foreach ($labels as $label) {
            $this->planted[$label] = $this->canary($label);
        }
    }

    /**
     * A canary for a prefixed token, a classic Storage API token and a Manage API token of each place. The secrets of
     * the last two have the 40 characters of a real one.
     */
    final protected function plantTokens(string ...$places): void
    {
        foreach ($places as $place) {
            $this->plant($place . '.token');
            foreach (['classic', 'manage'] as $shape) {
                $this->planted[$place . '.' . $shape] = $this->watchSecret(
                    $place . '.' . $shape,
                    'cnry' . bin2hex(random_bytes(18)),
                );
            }
        }
    }

    final protected function planted(string $label): string
    {
        return $this->planted[$label];
    }

    /**
     * What the process that runs the scenario needs. Call it after the last canary is planted.
     *
     * @return array<string, string>
     */
    final protected function scenarioEnvironment(): array
    {
        $canaries = json_encode($this->planted, JSON_THROW_ON_ERROR);
        $this->target ??= new WebServer(dirname(__DIR__) . '/canary-target.php', ['CANARIES' => $canaries]);

        $database = [];
        foreach (['HOST', 'PORT', 'USER', 'PASSWORD', 'DB'] as $name) {
            $database['TEST_DATABASE_' . $name] = (string) getenv('TEST_DATABASE_' . $name);
        }

        return $database + [
            'CANARIES' => $canaries,
            'CANARY_TARGET' => substr($this->target->url(), strlen('http://')),
            'CANARY_APP' => $this->appDirectory,
            'OTEL_RESOURCE_ATTRIBUTES' => sprintf(
                'my-app.owner=%s,my-app.note=%s,k8s.pod.name=%s',
                Canaries::tokensOf($this->planted, 'resource'),
                $this->planted('resource.plain'),
                Canaries::tokensOf($this->planted, 'resource.name'),
            ),
            'OTEL_INSTRUMENTATION_HTTP_CLIENT_CAPTURE_REQUEST_HEADERS'
                => 'authorization,cookie,x-storageapi-token,x-api-key,x-note',
            'OTEL_INSTRUMENTATION_HTTP_CLIENT_CAPTURE_RESPONSE_HEADERS' => 'set-cookie,x-auth-token,x-note',
        ];
    }

    /**
     * @param array<string, string> $knownLeaks those of the run mode
     */
    final protected function assertOnlyKnownLeaks(array $knownLeaks = []): void
    {
        $this->assertNoCanaryExported($knownLeaks + self::SCENARIO_KNOWN_LEAKS);
    }

    /**
     * @return list<array{
     *     name: string,
     *     kind: string,
     *     parent: string,
     *     scope: string,
     *     traceId: string,
     *     spanId: string,
     *     parentSpanId: string,
     *     traceState: string,
     *     status: array{code?: string, message?: string},
     *     attributes: array<string, mixed>,
     *     events: list<array<string, mixed>>,
     *     resource: array<string, mixed>,
     *     eventNames: list<string>,
     *     links: list<array<string, mixed>>,
     * }>
     */
    final protected function spans(): array
    {
        $spans = [];
        foreach ($this->exportedTraces() as $export) {
            array_push($spans, ...Collector::decode($export));
        }

        return $spans;
    }

    /**
     * Absent canaries prove nothing unless the places were recorded: here each place with what the redaction
     * left of it.
     *
     * @param string $rootSpan the name of the span that the exception of the scenario ends
     * @param int $runs how often the scenario ran
     */
    final protected function assertScenarioWasRecorded(string $rootSpan, int $runs = 1): void
    {
        $spans = $this->spans();
        $origin = 'http://' . substr((string) $this->target?->url(), strlen('http://'));
        $names = implode("\n", array_column($spans, 'name'));

        // outgoing HTTP: the URL of every call keeps its path, and secret query values and headers are replaced
        $calls = array_filter($spans, static function (array $span) use ($origin): bool {
            $url = $span['attributes']['url.full'] ?? null;

            return $span['kind'] === 'SPAN_KIND_CLIENT' && is_string($url) && str_starts_with($url, $origin . '/');
        });
        self::assertCount(4 * $runs, $calls, $names);
        // the two calls of Guzzle that failed: their exceptions are recorded, without their messages
        $messages = array_merge([], ...array_map(
            static fn(array $span): array => array_column($span['events'], 'exception.message'),
            array_values($calls),
        ));
        self::assertSame(array_fill(0, 2 * $runs, '[redacted]'), $messages);
        $headers = array_values($calls)[0]['attributes'];
        self::assertSame(
            sprintf('%s/ok/%s?token=[redacted]&sig=[redacted]', $origin, $this->planted('out.path')),
            $headers['url.full'],
        );
        foreach ([
            'http.request.header.authorization',
            'http.request.header.cookie',
            'http.request.header.x-storageapi-token',
            'http.request.header.x-api-key',
            'http.response.header.set-cookie',
            'http.response.header.x-auth-token',
        ] as $header) {
            self::assertSame(['values' => [['stringValue' => '[redacted]']]], $headers[$header] ?? null, $header);
        }
        $unreachable = sprintf('http://127.0.0.1:1/%s?token=[redacted]', $this->planted('unreachable.path'));
        self::assertContains($unreachable, array_map(
            static fn(array $span): mixed => $span['attributes']['url.full'] ?? null,
            $spans,
        ));

        // the database: statements without literals, errors without values
        $statements = array_map(static fn(array $span): mixed => $span['attributes']['db.query.text'] ?? '', $spans);
        self::assertContains(
            'SELECT id FROM canary WHERE email = ? OR email = ? OR email = ? OR n = ? /*?*/ --?',
            $statements,
        );
        self::assertContains('SELECT id FROM canary WHERE email = ? OR email = ?', $statements);
        $errors = implode("\n", array_map(static fn(array $span): string => $span['status']['message'] ?? '', $spans));
        foreach ([
            'Access denied for user',
            "Duplicate entry '?' for key",
            "near '?' at line 1",
            "Incorrect integer value: '?'",
            "Truncated incorrect DOUBLE value: '?'",
            "XPATH syntax error: '?'",
        ] as $error) {
            self::assertStringContainsString($error, $errors);
        }

        // the methods of the application
        $byName = array_column($spans, null, 'name');
        $recorded = $byName['event and link'] ?? null;
        self::assertNotNull($recorded, $names);
        self::assertSame(
            [[sprintf('sent %s %s', $origin, self::REDACTED_TOKENS)], [['my-app.url' => $origin]]],
            [$recorded['eventNames'], $recorded['links']],
        );
        $report = $byName['job report']['attributes'] ?? [];
        self::assertSame(
            [$origin, 'SELECT ?', self::REDACTED_TOKENS, $this->planted('attribute.plain')],
            [
                $report['my-app.callback'] ?? null,
                $report['db.query.text'] ?? null,
                $report['my-app.token'] ?? null,
                $report['my-app.note'] ?? null,
            ],
        );
        $step = $byName[sprintf('step %s %s %s', $origin, self::REDACTED_TOKENS, $this->planted('name.plain'))] ?? null;
        self::assertNotNull($step, $names);
        self::assertSame(
            [$origin, self::REDACTED_TOKENS, 'SELECT ?'],
            [
                $step['attributes']['my-app.target'] ?? null,
                $step['attributes']['my-app.token'] ?? null,
                $step['attributes']['db.query.text'] ?? null,
            ],
        );

        // exceptions on spans other than client ones: their messages and the ones that caused them
        $traces = [];
        foreach ($spans as $span) {
            if ($span['name'] === 'job call') {
                $traces[] = self::stackTrace($span);
            }
        }
        self::assertCount(7 * $runs, $traces, $names);
        self::assertStringContainsString('Webhook ' . $origin . ' failed', $traces[0]);
        self::assertStringContainsString('Caused by: ', $traces[0]);
        self::assertStringContainsString($this->planted('response.body'), $traces[0]);
        self::assertStringContainsString("Duplicate entry '?' for key", $traces[2]);
        self::assertStringContainsString("near '?' at line 1", $traces[3]);
        self::assertStringContainsString("Incorrect integer value: '?'", $traces[4]);
        self::assertStringContainsString("Truncated incorrect DOUBLE value: '?'", $traces[5]);
        self::assertStringContainsString($this->planted('db.other'), $traces[6]);

        // the exception that nothing catches
        $roots = array_values(array_filter($spans, static fn(array $span): bool => $span['name'] === $rootSpan));
        self::assertNotEmpty($roots, $names);
        $trace = self::stackTrace($roots[0]);
        self::assertStringContainsString(
            sprintf(self::ROOT_ERROR, substr($origin, strlen('http://')), $this->planted('exception.plain')),
            $trace,
        );
        self::assertStringContainsString('Caused by: ', $trace);
        self::assertStringContainsString("Duplicate entry '?' for key", $trace);
        self::assertSame('STATUS_CODE_ERROR', $roots[0]['status']['code'] ?? null);

        // the resource
        $resource = $roots[0]['resource'];
        self::assertSame(
            [
                self::REDACTED_TOKENS,
                $this->planted('resource.plain'),
                sprintf(
                    '[redacted] 578-67319-%s 67319-%s',
                    $this->planted('resource.name.classic'),
                    $this->planted('resource.name.manage'),
                ),
                false,
                false,
            ],
            [
                $resource['my-app.owner'] ?? null,
                $resource['my-app.note'] ?? null,
                $resource['k8s.pod.name'] ?? null,
                isset($resource['process.command_args']),
                isset($resource['process.command_line']),
            ],
        );
    }

    /**
     * The trace state that a caller sends: the package removes its tokens and the secrets of its URLs.
     */
    final protected function traceState(): string
    {
        $this->plant('tracestate', 'tracestate.userinfo', 'tracestate.path');
        $this->plantTokens('tracestate');

        return sprintf(
            'vendor=%s,token=%s,hook=https://user:%s@files.example.com/%s',
            $this->planted('tracestate'),
            Canaries::tokensOf($this->planted, 'tracestate'),
            $this->planted('tracestate.userinfo'),
            $this->planted('tracestate.path'),
        );
    }

    final protected function exportedTraceState(): string
    {
        return sprintf(
            'vendor=%s,token=%s,hook=https://files.example.com',
            $this->planted('tracestate'),
            self::REDACTED_TOKENS,
        );
    }

    /**
     * The request that a web application receives, with canaries in its URL and headers.
     *
     * @return array{path: string, headers: array<string, string>}
     */
    final protected function incomingRequest(): array
    {
        $this->plant(
            'in.path',
            'in.query',
            'in.query.plain',
            'in.query.url',
            'in.query.nested',
            'in.query.deep',
            'in.query.space',
            'in.query.keymark',
            'in.header.authorization',
            'in.header.cookie',
            'in.header.apikey',
            'in.header.plain',
            'in.useragent',
        );

        return [
            'path' => sprintf(
                '/canary/%s?token=%s&q=%s&redirect=%s&rd=%s&deep=/w?b=/x?c=/y?d=/z?token=%s'
                . '&next=%s&access_token?type=%s',
                $this->planted('in.path'),
                $this->planted('in.query'),
                $this->planted('in.query.plain'),
                rawurlencode('http://user:' . $this->planted('in.query.url') . '@files.example.com/x'),
                rawurlencode('/app?token=' . $this->planted('in.query.nested')),
                $this->planted('in.query.deep'),
                rawurlencode('/app?next=https://a.test/team%20folder?token=' . $this->planted('in.query.space')),
                $this->planted('in.query.keymark'),
            ),
            'headers' => [
                'Authorization' => 'Bearer ' . $this->planted('in.header.authorization'),
                'Cookie' => 'session=' . $this->planted('in.header.cookie'),
                'X-Api-Key' => $this->planted('in.header.apikey'),
                'X-Note' => $this->planted('in.header.plain'),
                'User-Agent' => 'canary-caller ' . $this->planted('in.useragent'),
                'traceparent' => '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01',
                'tracestate' => $this->traceState(),
            ],
        ];
    }

    /**
     * @return array<string, string> the known leaks of a received request
     */
    final protected function incomingKnownLeaks(): array
    {
        return [
            'in.path' => 'record 0027: secrets in the path of a received request',
            'in.query.plain' => 'record 0027: secrets under query keys that are not listed',
            'in.query.deep' => 'record 0027: a secret in a relative URL nested more than three levels deep',
            'in.useragent' => 'record 0027: the user agent',
            'tracestate' => 'record 0027: a plain value in the trace state',
        ];
    }

    final protected function assertRequestWasRecorded(): void
    {
        $server = array_column($this->spans(), null, 'name')['GET canary'] ?? null;
        self::assertNotNull($server);
        self::assertSame('SPAN_KIND_SERVER', $server['kind']);
        $url = $server['attributes']['url.full'] ?? '';
        self::assertIsString($url);
        self::assertStringContainsString('/canary/' . $this->planted('in.path'), $url);
        self::assertStringContainsString('token=[redacted]', $url);
        self::assertStringContainsString('rd=/app?token=[redacted]', $url);
        self::assertStringContainsString('next=/app?next=https://a.test&', $url);
        self::assertStringContainsString('access_token%3Ftype=[redacted]', $url);
        self::assertStringContainsString('redirect=http://files.example.com', $url);
        self::assertSame($this->exportedTraceState(), $server['traceState']);
    }

    /**
     * The package does not redact logs: it only adds the ids of the span to the records.
     */
    final protected function assertLogRecordHasTheIdsOfItsSpan(string $logs): void
    {
        $lines = array_filter(
            explode("\n", $logs),
            fn(string $line): bool => str_contains($line, $this->planted('log.message')),
        );
        self::assertNotEmpty($lines, $logs);
        // also in a line that the log of a server has encoded again
        self::assertMatchesRegularExpression('~trace_id\\\\?":\\\\?"[0-9a-f]{32}~', implode("\n", $lines));
        self::assertStringContainsString($this->planted('log.context'), implode("\n", $lines));
    }

    /**
     * @param array{events: list<array<string, mixed>>, name: string} $span
     */
    private static function stackTrace(array $span): string
    {
        $traces = array_filter(array_column($span['events'], 'exception.stacktrace'), is_string(...));
        self::assertNotEmpty($traces, 'No exception on ' . $span['name']);

        return implode("\n", $traces);
    }
}
