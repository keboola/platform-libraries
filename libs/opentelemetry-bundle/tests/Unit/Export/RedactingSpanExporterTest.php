<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Export;

use Closure;
use Generator;
use GuzzleHttp\Client;
use GuzzleHttp\Exception\GuzzleException;
use GuzzleHttp\Handler\MockHandler;
use GuzzleHttp\HandlerStack;
use GuzzleHttp\Psr7\Response;
use Keboola\OpenTelemetryBundle\Export\RedactingSpanExporter;
use Keboola\OpenTelemetryBundle\Tests\Support\ArrayLogWriter;
use Keboola\OpenTelemetryBundle\Tests\Support\ScriptedSpanExporter;
use Keboola\OpenTelemetryBundle\Tests\Support\SpanRecorder;
use OpenTelemetry\API\Behavior\Internal\Logging;
use OpenTelemetry\API\Trace\Span;
use OpenTelemetry\API\Trace\SpanContext;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\API\Trace\StatusCode;
use OpenTelemetry\API\Trace\TraceFlags;
use OpenTelemetry\API\Trace\TraceState;
use OpenTelemetry\Context\Context;
use OpenTelemetry\Contrib\Otlp\SpanConverter;
use OpenTelemetry\SDK\Common\Attribute\Attributes;
use OpenTelemetry\SDK\Resource\ResourceInfo;
use OpenTelemetry\SDK\Trace\SpanDataInterface;
use PDOException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use RuntimeException;
use Throwable;

/**
 * Secrets are planted as "SECRET-CANARY-…" and must not appear anywhere in what is handed on.
 */
class RedactingSpanExporterTest extends TestCase
{
    private const CANARY = 'SECRET-CANARY';
    private const PDO_SCOPE = 'io.opentelemetry.contrib.php.pdo';
    private const GUZZLE_SCOPE = 'io.opentelemetry.contrib.php.guzzle';
    private const SECRET_URL = 'https://user:SECRET-CANARY-userinfo@hooks.example.com/services/SECRET-CANARY-path'
        . '?sig=SECRET-CANARY-query';

    private SpanRecorder $recorder;

    protected function setUp(): void
    {
        parent::setUp();
        $this->recorder = new SpanRecorder();
    }

    public static function httpClientScopeProvider(): Generator
    {
        yield 'guzzle' => [self::GUZZLE_SCOPE];
        yield 'symfony' => ['io.opentelemetry.contrib.php.symfony_http'];
        yield 'application' => ['my-app'];
    }

    /**
     * @param non-empty-string $scope
     */
    #[DataProvider('httpClientScopeProvider')]
    public function testHttpClientSpanKeepsThePathAndOnlyTheExceptionType(string $scope): void
    {
        $exception = $this->guzzleServerError('response body SECRET-CANARY-body');
        $url = 'https://user:SECRET-CANARY-userinfo@hooks.example.com/services/T0/B1?sig=SECRET-CANARY-query';
        $span = $this->recorder->span('GET', $scope)
            ->setSpanKind(SpanKind::KIND_CLIENT)
            ->setAttributes([
                'http.request.method' => 'GET',
                'url.full' => $url,
                'http.url' => $url,
                'url.original' => $url,
                'url.path' => '/services/T0/B1',
                'url.query' => 'sig=SECRET-CANARY-query',
                'url.fragment' => 'SECRET-CANARY-fragment',
                'http.target' => '/services/T0/B1',
                'server.address' => 'hooks.example.com',
            ])
            ->startSpan();
        $span->recordException($exception)->setStatus(StatusCode::STATUS_ERROR, $exception->getMessage())->end();

        $redacted = $this->redact()[0];

        self::assertSame(
            [
                'http.request.method' => 'GET',
                'url.full' => 'https://hooks.example.com/services/T0/B1?sig=[redacted]',
                'http.url' => 'https://hooks.example.com/services/T0/B1?sig=[redacted]',
                'url.original' => 'https://hooks.example.com/services/T0/B1?sig=[redacted]',
                'url.path' => '/services/T0/B1',
                'url.query' => 'sig=[redacted]',
                'http.target' => '/services/T0/B1',
                'server.address' => 'hooks.example.com',
            ],
            $redacted->getAttributes()->toArray(),
        );
        self::assertSame(StatusCode::STATUS_ERROR, $redacted->getStatus()->getCode());
        self::assertSame('[redacted]', $redacted->getStatus()->getDescription());
        $event = $redacted->getEvents()[0]->getAttributes();
        self::assertSame($exception::class, $event->get('exception.type'));
        self::assertSame('[redacted]', $event->get('exception.message'));
        self::assertStringStartsWith(
            "GuzzleHttp.Exception.ServerException: [redacted]\n\tat ",
            self::string($event->get('exception.stacktrace')),
        );
    }

    public function testClientSpanThatIsNotHttpKeepsItsAttributes(): void
    {
        $attributes = [
            'rpc.system' => 'grpc',
            'rpc.service' => 'google.pubsub.v1.Publisher',
            'rpc.method' => 'Publish',
            'rpc.grpc.status_code' => 14,
            'messaging.system' => 'aws_sqs',
            'messaging.destination.name' => 'jobs',
            'server.address' => 'queue.example.com',
            'server.port' => 443,
            'aws.request_id' => '79104EXAMPLEB723',
            'my_app.keys' => ['users:1', 'users:2'],
        ];
        $this->recorder->span('Publish')
            ->setSpanKind(SpanKind::KIND_CLIENT)
            ->setAttributes($attributes)
            ->startSpan()
            ->end();

        self::assertSame($attributes, $this->redact()[0]->getAttributes()->toArray());
    }

    public static function localKindProvider(): Generator
    {
        yield 'server' => [SpanKind::KIND_SERVER];
        yield 'consumer' => [SpanKind::KIND_CONSUMER];
        yield 'internal' => [SpanKind::KIND_INTERNAL];
        yield 'producer' => [SpanKind::KIND_PRODUCER];
    }

    /**
     * @param SpanKind::KIND_* $kind
     */
    #[DataProvider('localKindProvider')]
    public function testUncaughtGuzzleExceptionLeavesOnlyTheOrigin(int $kind): void
    {
        $exception = $this->guzzleServerError('');
        $span = $this->recorder->span('work')->setSpanKind($kind)->startSpan();
        $span->recordException($exception)->setStatus(StatusCode::STATUS_ERROR, $exception->getMessage())->end();

        $redacted = $this->redact()[0];

        $expected = 'Server error: `GET https://hooks.example.com` resulted in a `500 Internal Server Error` response';
        self::assertSame($expected, trim($redacted->getStatus()->getDescription()));
        $event = $redacted->getEvents()[0]->getAttributes();
        self::assertSame($expected, trim(self::string($event->get('exception.message'))));
        self::assertStringContainsString($expected, self::string($event->get('exception.stacktrace')));
        self::assertStringContainsString("\n\tat ", self::string($event->get('exception.stacktrace')));
    }

    /**
     * @param SpanKind::KIND_* $kind
     */
    #[DataProvider('localKindProvider')]
    public function testWrappedExceptionIsRedactedInTheStackTrace(int $kind): void
    {
        $exception = new RuntimeException('Delivery failed', 0, $this->connectError());
        $span = $this->recorder->span('work')->setSpanKind($kind)->startSpan();
        $span->recordException($exception)->end();

        $trace = self::string($this->redact()[0]->getEvents()[0]->getAttributes()->get('exception.stacktrace'));

        self::assertStringContainsString('Caused by: GuzzleHttp.Exception.ConnectException', $trace);
        self::assertStringContainsString('for http://127.0.0.1:1', $trace);
    }

    /**
     * @return iterable<string, array{SpanKind::KIND_*}>
     */
    public static function requestUrlKindProvider(): iterable
    {
        yield 'client' => [SpanKind::KIND_CLIENT];
        yield 'server' => [SpanKind::KIND_SERVER];
        yield 'consumer' => [SpanKind::KIND_CONSUMER];
        yield 'internal' => [SpanKind::KIND_INTERNAL];
    }

    /**
     * @param SpanKind::KIND_* $kind
     */
    #[DataProvider('requestUrlKindProvider')]
    public function testRequestUrlKeepsThePath(int $kind): void
    {
        $this->recorder->span('GET jobs')
            ->setSpanKind($kind)
            ->setAttributes([
                'url.full' => 'https://u:SECRET-CANARY-u@api.example.com/jobs?token=SECRET-CANARY-t&limit=10',
                'url.path' => '/jobs',
                'url.query' => 'sig=SECRET-CANARY-s&page=2',
                'url.fragment' => 'SECRET-CANARY-f',
                'http.target' => '/jobs?code=SECRET-CANARY-c',
            ])
            ->startSpan()
            ->end();

        self::assertSame(
            [
                'url.full' => 'https://api.example.com/jobs?token=[redacted]&limit=10',
                'url.path' => '/jobs',
                'url.query' => 'sig=[redacted]&page=2',
                'http.target' => '/jobs?code=[redacted]',
            ],
            $this->redact()[0]->getAttributes()->toArray(),
        );
    }

    /**
     * @param SpanKind::KIND_* $kind
     */
    #[DataProvider('requestUrlKindProvider')]
    public function testRequestUrlHidesTheValueOfAKeyWithAQuestionMark(int $kind): void
    {
        $this->recorder->span('GET jobs')
            ->setSpanKind($kind)
            ->setAttributes([
                'url.query' => 'access_token?type=SECRET-CANARY-q&page=2',
                'http.target' => '/jobs?password?=SECRET-CANARY-p',
            ])
            ->startSpan()
            ->end();

        self::assertSame(
            [
                'url.query' => 'access_token?type=[redacted]&page=2',
                'http.target' => '/jobs?password?=[redacted]',
            ],
            $this->redact()[0]->getAttributes()->toArray(),
        );
    }

    /**
     * @param SpanKind::KIND_* $kind
     */
    #[DataProvider('requestUrlKindProvider')]
    public function testRequestUrlCutsAUrlInAValueWithASpaceInItsSecret(int $kind): void
    {
        $rd = '%2Fapp%3Fnext%3Dhttps%3A%2F%2Fidp.test%2Fauth%3Fstate%3D%257B%2522csrf%2522%253A%2522TAIL%2522%257D';
        $this->recorder->span('GET jobs')
            ->setSpanKind($kind)
            ->setAttributes(['url.query' => 'rd=' . $rd, 'http.target' => '/cb?rd=' . $rd])
            ->startSpan()
            ->end();

        self::assertSame(
            ['url.query' => 'rd=/app?next=https://idp.test', 'http.target' => '/cb?rd=/app?next=https://idp.test'],
            $this->redact()[0]->getAttributes()->toArray(),
        );
    }

    public function testEveryOtherTextLosesUrlsAndTokens(): void
    {
        $linked = SpanContext::create('0af7651916cd43dd8448eb211c80319c', 'b7ad6b7169203331');
        $this->recorder->span('call http://a.test/SECRET-CANARY-name with kbc_at_SECRET-CANARY-name')
            ->setSpanKind(SpanKind::KIND_PRODUCER)
            ->addLink($linked, ['note' => 'http://a.test/SECRET-CANARY-link', 'token' => 'kbc_pat_SECRET-CANARY-link'])
            ->setAttributes([
                'url.full' => 'https://a.test/SECRET-CANARY-producer',
                'note' => 'kbc_sapi_SECRET-CANARY-note',
                'list' => ['http://a.test/SECRET-CANARY-list', 'kbc_at_SECRET-CANARY-list', 'plain'],
                'count' => 3,
                'flag' => true,
                'ratio' => 0.5,
            ])
            ->startSpan()
            ->addEvent('seen http://a.test/SECRET-CANARY-event', ['note' => 'http://a.test/SECRET-CANARY-event'])
            ->setStatus(StatusCode::STATUS_ERROR, 'kbc_at_SECRET-CANARY-status')
            ->end();

        $redacted = $this->redact()[0];

        self::assertSame('call http://a.test with [redacted]', $redacted->getName());
        self::assertSame('[redacted]', $redacted->getStatus()->getDescription());
        self::assertSame(
            [
                'url.full' => 'https://a.test',
                'note' => '[redacted]',
                'list' => ['http://a.test', '[redacted]', 'plain'],
                'count' => 3,
                'flag' => true,
                'ratio' => 0.5,
            ],
            $redacted->getAttributes()->toArray(),
        );
        self::assertSame('seen http://a.test', $redacted->getEvents()[0]->getName());
        self::assertSame('[redacted]', $redacted->getLinks()[0]->getAttributes()->get('token'));
        self::assertEquals($linked, $redacted->getLinks()[0]->getSpanContext());
    }

    public function testSecretHeadersAreReplaced(): void
    {
        $this->recorder->span('GET')
            ->setSpanKind(SpanKind::KIND_CLIENT)
            ->setAttributes([
                'http.request.header.authorization' => ['Bearer SECRET-CANARY-a', 'Basic SECRET-CANARY-b'],
                'http.request.header.proxy-authorization' => 'SECRET-CANARY-c',
                'http.request.header.cookie' => ['SECRET-CANARY-d'],
                'http.response.header.set-cookie' => ['SECRET-CANARY-e'],
                'http.request.header.x-storageapi-token' => ['SECRET-CANARY-f'],
                'http.request.header.x-client-secret' => ['SECRET-CANARY-g'],
                'http.request.header.x-password' => ['SECRET-CANARY-h'],
                'http.request.header.x-api-key' => ['SECRET-CANARY-i'],
                'http.request.header.x_api_key' => ['SECRET-CANARY-j'],
                'http.request.header.x-hub-signature-256' => ['SECRET-CANARY-k'],
                'http.request.header.x-auth' => ['SECRET-CANARY-l'],
                'http.request.header.x-encryption-key' => ['SECRET-CANARY-n'],
                'http.request.header.x_access_key' => 'SECRET-CANARY-o',
                'http.request.header.x-session-id' => ['SECRET-CANARY-p'],
                'http.request.header.session' => ['SECRET-CANARY-q'],
                'http.request.header.sid' => ['SECRET-CANARY-r'],
                'http.request.header.x-credential' => ['SECRET-CANARY-s'],
                'http.request.header.x-passwd' => ['SECRET-CANARY-t'],
                'http.request.header.x-pwd' => ['SECRET-CANARY-u'],
                'http.request.header.x-jwt-assertion' => ['SECRET-CANARY-v'],
                'http.request.header.x-keyboard' => ['qwerty'],
                'http.request.header.content-type' => ['application/json'],
                'http.request.header.referer' => ['https://a.test/SECRET-CANARY-m'],
            ])
            ->startSpan()
            ->end();

        $attributes = $this->redact()[0]->getAttributes()->toArray();

        self::assertSame(['[redacted]', '[redacted]'], $attributes['http.request.header.authorization']);
        self::assertSame('[redacted]', $attributes['http.request.header.proxy-authorization']);
        self::assertSame(['application/json'], $attributes['http.request.header.content-type']);
        self::assertSame(['https://a.test'], $attributes['http.request.header.referer']);
        self::assertSame(['qwerty'], $attributes['http.request.header.x-keyboard']);
    }

    public static function databaseSpanProvider(): Generator
    {
        yield 'with a system' => [['db.system.name' => 'mysql']];
        yield 'failed connect without a system' => [[]];
    }

    /**
     * @param array<non-empty-string, string> $attributes
     */
    #[DataProvider('databaseSpanProvider')]
    public function testDatabaseClientSpanKeepsTheErrorCodes(array $attributes): void
    {
        $message = 'SQLSTATE[40001]: Serialization failure: 1213 Deadlock found when trying to get lock';
        $span = $this->recorder->span('PDOStatement::execute', self::PDO_SCOPE)
            ->setSpanKind(SpanKind::KIND_CLIENT)
            ->setAttributes($attributes)
            ->startSpan();
        $span->recordException(new PDOException($message))->setStatus(StatusCode::STATUS_ERROR, $message)->end();

        $redacted = $this->redact()[0];

        self::assertSame($message, $redacted->getStatus()->getDescription());
        $event = $redacted->getEvents()[0]->getAttributes();
        self::assertSame($message, $event->get('exception.message'));
        self::assertStringStartsWith('PDOException: ' . $message, self::string($event->get('exception.stacktrace')));
    }

    public function testDatabaseClientSpanLosesLiteralsAndEchoedValues(): void
    {
        $message = "SQLSTATE[23000]: Integrity constraint violation: 1062 Duplicate entry 'SECRET-CANARY-dup' "
            . "for key 'uniq.uv', value 'SECRET-CANARY-other'";
        $span = $this->recorder->span('PDOStatement::execute', self::PDO_SCOPE)
            ->setSpanKind(SpanKind::KIND_CLIENT)
            ->setAttributes([
                'db.system.name' => 'mysql',
                'db.query.text' => 'SELECT * FROM users WHERE email = "SECRET-CANARY-mail" AND id = 42',
                'db.statement' => "SET PASSWORD = 'SECRET-CANARY-set'",
            ])
            ->startSpan();
        $span->recordException(new RuntimeException('Query failed', 0, new PDOException($message)))
            ->setStatus(StatusCode::STATUS_ERROR, $message)
            ->end();

        $redacted = $this->redact()[0];

        self::assertSame(
            'SELECT * FROM users WHERE email = ? AND id = ?',
            $redacted->getAttributes()->get('db.query.text'),
        );
        self::assertSame('SET PASSWORD = ?', $redacted->getAttributes()->get('db.statement'));
        self::assertSame(
            "SQLSTATE[23000]: Integrity constraint violation: 1062 Duplicate entry '?' for key '?', value '?'",
            $redacted->getStatus()->getDescription(),
        );
    }

    public function testStatementOfAPdoSpanWithoutASystemLosesDoubleQuotedStrings(): void
    {
        // auto-pdo sets no system on the fetchAll span of a statement that PDO::query() returned
        $this->recorder->span('PDOStatement::fetchAll', self::PDO_SCOPE)
            ->setSpanKind(SpanKind::KIND_CLIENT)
            ->setAttribute('db.query.text', 'SELECT * FROM users WHERE email = "SECRET-CANARY-mail"')
            ->startSpan()
            ->end();

        self::assertSame(
            'SELECT * FROM users WHERE email = ?',
            $this->redact()[0]->getAttributes()->get('db.query.text'),
        );
    }

    public function testStatementsAreRedactedOnEverySpanAndInEventsAndLinks(): void
    {
        $statement = ['db.query.text' => 'SELECT "SECRET-CANARY-q"'];
        $this->recorder->span('query')
            ->addLink(SpanContext::create('0af7651916cd43dd8448eb211c80319c', 'b7ad6b7169203331'), $statement)
            ->setAttributes(['db.system.name' => 'mysql'] + $statement)
            ->startSpan()
            ->addEvent('statement', $statement)
            ->end();

        $redacted = $this->redact()[0];

        self::assertSame('SELECT ?', $redacted->getAttributes()->get('db.query.text'));
        self::assertSame('SELECT ?', $redacted->getEvents()[0]->getAttributes()->get('db.query.text'));
        self::assertSame('SELECT ?', $redacted->getLinks()[0]->getAttributes()->get('db.query.text'));
    }

    /**
     * @param SpanKind::KIND_* $kind
     */
    #[DataProvider('localKindProvider')]
    public function testDatabaseEchoIsRemovedFromTheSpanTheExceptionReaches(int $kind): void
    {
        $previous = new PDOException(
            "SQLSTATE[23000]: 1062 Duplicate entry 'SECRET-CANARY-mail@example.com' for key 'users.email'",
        );
        $exception = new RuntimeException(
            "SQLSTATE[42000]: 1064 right syntax to use near 'SELEC 'SECRET-CANARY-near' FROM t' at line 1",
            0,
            $previous,
        );
        $span = $this->recorder->span('work')->setSpanKind($kind)->startSpan();
        $span->recordException($exception)->setStatus(StatusCode::STATUS_ERROR, $exception->getMessage())->end();

        $redacted = $this->redact()[0];

        self::assertSame(
            "SQLSTATE[42000]: 1064 right syntax to use near '?' at line 1",
            $redacted->getStatus()->getDescription(),
        );
        // only database client spans lose every quoted value
        self::assertStringContainsString(
            "Duplicate entry '?' for key 'users.email'",
            self::string($redacted->getEvents()[0]->getAttributes()->get('exception.stacktrace')),
        );
    }

    /**
     * @param SpanKind::KIND_* $kind
     */
    #[DataProvider('localKindProvider')]
    public function testEchoedValueOfAFailedConversionIsRemoved(int $kind): void
    {
        $exception = new PDOException(
            "SQLSTATE[22007]: 1292 Truncated incorrect DOUBLE value: 'SECRET-CANARY-token'",
        );
        $span = $this->recorder->span('work')->setSpanKind($kind)->startSpan();
        $span->recordException($exception)->setStatus(StatusCode::STATUS_ERROR, $exception->getMessage())->end();

        self::assertSame(
            "SQLSTATE[22007]: 1292 Truncated incorrect DOUBLE value: '?'",
            $this->redact()[0]->getStatus()->getDescription(),
        );
    }

    public function testBoundValuesOfAStatementAreReplaced(): void
    {
        $parameters = [
            'db.query.parameter.0' => 'SECRET-CANARY-first',
            'db.query.parameter.email' => 'SECRET-CANARY-second',
        ];
        $this->recorder->span('query')
            ->setSpanKind(SpanKind::KIND_CLIENT)
            ->setAttributes(['db.system.name' => 'mysql', 'db.query.parameter.id' => 42] + $parameters)
            ->startSpan()
            ->addEvent('statement', $parameters)
            ->end();

        $redacted = $this->redact()[0];

        self::assertSame(
            [
                'db.system.name' => 'mysql',
                'db.query.parameter.id' => '[redacted]',
                'db.query.parameter.0' => '[redacted]',
                'db.query.parameter.email' => '[redacted]',
            ],
            $redacted->getAttributes()->toArray(),
        );
        self::assertSame('[redacted]', $redacted->getEvents()[0]->getAttributes()->get('db.query.parameter.email'));
    }

    public function testKeepsEverythingThatIsNotText(): void
    {
        $span = $this->recorder->span('work')->setSpanKind(SpanKind::KIND_SERVER)->startSpan();
        $span->addEvent('event')->end();
        $original = $this->recorder->finishedSpans()[0];

        $redacted = $this->redact()[0];

        self::assertSame($original->getKind(), $redacted->getKind());
        self::assertEquals($original->getContext(), $redacted->getContext());
        self::assertEquals($original->getParentContext(), $redacted->getParentContext());
        self::assertSame($original->getTraceId(), $redacted->getTraceId());
        self::assertSame($original->getSpanId(), $redacted->getSpanId());
        self::assertSame($original->getParentSpanId(), $redacted->getParentSpanId());
        self::assertSame($original->getStartEpochNanos(), $redacted->getStartEpochNanos());
        self::assertSame($original->getEndEpochNanos(), $redacted->getEndEpochNanos());
        self::assertSame($original->hasEnded(), $redacted->hasEnded());
        self::assertSame($original->getResource(), $redacted->getResource());
        self::assertSame($original->getInstrumentationScope(), $redacted->getInstrumentationScope());
        self::assertSame($original->getTotalDroppedEvents(), $redacted->getTotalDroppedEvents());
        self::assertSame($original->getTotalDroppedLinks(), $redacted->getTotalDroppedLinks());
        self::assertSame(
            $original->getEvents()[0]->getEpochNanos(),
            $redacted->getEvents()[0]->getEpochNanos(),
        );
    }

    public static function runtimeProvider(): Generator
    {
        // in a web request, argv[0] is the query string
        yield 'built-in web server' => ['cli-server', false];
        yield 'Apache' => ['apache2handler', false];
        yield 'FrankenPHP' => ['frankenphp', false];
        yield 'command line' => ['cli', true];
        yield 'debugger' => ['phpdbg', true];
    }

    #[DataProvider('runtimeProvider')]
    public function testKeepsTheProcessCommandOfCommandLineProcessesOnly(string $runtime, bool $kept): void
    {
        $this->recorder = new SpanRecorder(ResourceInfo::create(Attributes::create([
            'service.name' => 'my-app',
            'process.runtime.name' => $runtime,
            'process.command' => 'bin/console',
            'process.command_args' => ['bin/console', '--password=x'],
            'process.command_line' => 'bin/console --password=x',
        ]), 'https://opentelemetry.io/schemas/1.38.0'));
        $this->recorder->span('first')->startSpan()->end();
        $this->recorder->span('second')->startSpan()->end();

        $redacted = $this->redact();

        $expected = ['service.name' => 'my-app', 'process.runtime.name' => $runtime]
            + ($kept ? ['process.command' => 'bin/console'] : []);
        self::assertSame($expected, $redacted[0]->getResource()->getAttributes()->toArray());
        self::assertSame(
            'https://opentelemetry.io/schemas/1.38.0',
            $redacted[0]->getResource()->getSchemaUrl(),
        );
        self::assertSame($redacted[0]->getResource(), $redacted[1]->getResource());
    }

    public function testTokensAreRemovedFromTheResource(): void
    {
        $this->recorder = new SpanRecorder(ResourceInfo::create(Attributes::create([
            'service.name' => 'my-app',
            'process.runtime.name' => 'cli',
            'deployment.note' => 'kbc_sapi_SECRET-CANARY-note',
            'deployment.list' => ['kbc_at_SECRET-CANARY-list', 'plain'],
            'process.pid' => 7,
        ])));
        $this->recorder->span('work')->startSpan()->end();

        self::assertSame(
            [
                'service.name' => 'my-app',
                'process.runtime.name' => 'cli',
                'deployment.note' => '[redacted]',
                'deployment.list' => ['[redacted]', 'plain'],
                'process.pid' => 7,
            ],
            $this->redact()[0]->getResource()->getAttributes()->toArray(),
        );
    }

    public function testTokensAndUrlsAreRemovedFromTheExportedTraceState(): void
    {
        $state = 'vendor=kbc_sapi_SECRET-CANARY-state,'
            . 'hook=https://user:SECRET-CANARY-userinfo@hooks.example.com/SECRET-CANARY-path,'
            // a key cannot hold the placeholder
            . 'kbc_sapi_secretkey=1,plain=value';
        $caller = SpanContext::createFromRemoteParent(
            '0af7651916cd43dd8448eb211c80319c',
            'b7ad6b7169203331',
            TraceFlags::SAMPLED,
            new TraceState($state),
        );
        $this->recorder->span('work')
            ->setParent(Span::wrap($caller)->storeInContext(Context::getRoot()))
            ->addLink($caller)
            ->startSpan()
            ->end();
        $original = $this->recorder->finishedSpans()[0];

        $redacted = $this->redact()[0];

        $expected = 'vendor=[redacted],hook=https://hooks.example.com,plain=value';
        $link = $redacted->getLinks()[0]->getSpanContext();
        foreach ([$redacted->getContext(), $redacted->getParentContext(), $link] as $context) {
            self::assertSame($expected, (string) $context->getTraceState());
            self::assertSame($caller->getTraceId(), $context->getTraceId());
            self::assertTrue($context->isSampled());
        }
        self::assertSame($original->getSpanId(), $redacted->getContext()->getSpanId());
        self::assertSame([false, true, true], [
            $redacted->getContext()->isRemote(),
            $redacted->getParentContext()->isRemote(),
            $link->isRemote(),
        ]);
        // only the exported copy: what the process propagates stays as it came
        self::assertSame($state, (string) $original->getContext()->getTraceState());
        self::assertSame($state, (string) $caller->getTraceState());
    }

    public function testDropsATraceStateWithAMemberThatRedactionMakesTooLong(): void
    {
        // 256 characters are the most a value can have, and the placeholder is longer than this token
        $caller = SpanContext::createFromRemoteParent(
            '0af7651916cd43dd8448eb211c80319c',
            'b7ad6b7169203331',
            TraceFlags::SAMPLED,
            new TraceState('long=' . str_repeat('x', 247) . ' kbc_a_b,plain=value'),
        );
        $this->recorder->span('work')
            ->setParent(Span::wrap($caller)->storeInContext(Context::getRoot()))
            ->startSpan()
            ->end();

        self::assertSame('', (string) $this->redact()[0]->getContext()->getTraceState());
    }

    public function testReplacesWholeValuesWhenARegularExpressionFails(): void
    {
        $exception = $this->guzzleServerError('');
        $span = $this->recorder->span('work http://a.test/SECRET-CANARY-name')
            ->setSpanKind(SpanKind::KIND_SERVER)
            ->setAttributes([
                'url.full' => self::SECRET_URL,
                'db.system.name' => 'mysql',
                'db.query.text' => str_repeat("SELECT 'SECRET-CANARY-sql' ", 20),
            ])
            ->startSpan();
        $span->recordException($exception)->setStatus(StatusCode::STATUS_ERROR, $exception->getMessage())->end();

        $redacted = $this->redact(function (callable $export): void {
            $backtrackLimit = (string) ini_set('pcre.backtrack_limit', '1');
            $jit = (string) ini_set('pcre.jit', '0');
            try {
                $export();
            } finally {
                ini_set('pcre.backtrack_limit', $backtrackLimit);
                ini_set('pcre.jit', $jit);
            }
        })[0];

        self::assertSame('[redacted]', $redacted->getAttributes()->get('db.query.text'));
    }

    public function testDropsASpanThatCannotBeProcessed(): void
    {
        $this->recorder->span('good')->startSpan()->end();
        $broken = self::createStub(SpanDataInterface::class);
        $broken->method('getKind')->willThrowException(new RuntimeException('broken'));
        $inner = new ScriptedSpanExporter([true]);
        $log = new ArrayLogWriter();
        Logging::setLogWriter($log);

        try {
            $exported = (new RedactingSpanExporter($inner))
                ->export([$broken, ...$this->recorder->finishedSpans()])
                ->await();
        } finally {
            Logging::reset();
        }

        self::assertTrue($exported);
        self::assertCount(1, $inner->batches[0]);
        self::assertSame('good', $inner->batches[0][0]->getName());
        self::assertCount(1, $log->records);
        self::assertSame(['error' => RuntimeException::class], array_intersect_key($log->records[0], ['error' => 1]));
    }

    public function testDelegatesShutdownAndForceFlush(): void
    {
        $inner = new ScriptedSpanExporter([]);
        $exporter = new RedactingSpanExporter($inner);

        self::assertTrue($exporter->forceFlush());
        self::assertTrue($exporter->shutdown());
        self::assertSame(['forceFlush', 'shutdown'], $inner->delegated);
    }

    /**
     * Passes the recorded spans through the exporter and checks the whole OTLP payload for canaries.
     *
     * @param (Closure(callable(): void): void)|null $around runs the export
     * @return list<SpanDataInterface>
     */
    private function redact(?Closure $around = null): array
    {
        $spans = $this->recorder->finishedSpans();
        $inner = new ScriptedSpanExporter([true]);
        $export = static function () use ($inner, $spans): void {
            self::assertTrue((new RedactingSpanExporter($inner))->export($spans)->await());
        };

        $around === null ? $export() : $around($export);

        $redacted = $inner->batches[0];
        self::assertCount(count($spans), $redacted);
        $payload = (new SpanConverter())->convert($redacted)->serializeToJsonString();
        self::assertStringNotContainsString(self::CANARY, $payload);

        return $redacted;
    }

    private function guzzleServerError(string $body): Throwable
    {
        $client = new Client(['handler' => HandlerStack::create(new MockHandler([new Response(500, [], $body)]))]);

        try {
            $client->request('GET', self::SECRET_URL);
        } catch (GuzzleException $e) {
            self::assertStringContainsString('SECRET-CANARY-path', $e->getMessage());

            return $e;
        }
        self::fail('The request must fail');
    }

    private function connectError(): Throwable
    {
        try {
            (new Client())->request('GET', 'http://127.0.0.1:1/SECRET-CANARY-path?sig=SECRET-CANARY-query', [
                'connect_timeout' => 1,
            ]);
        } catch (GuzzleException $e) {
            self::assertStringContainsString('SECRET-CANARY-path', $e->getMessage());

            return $e;
        }
        self::fail('The request must fail');
    }

    private static function string(mixed $value): string
    {
        self::assertIsString($value);

        return $value;
    }
}
