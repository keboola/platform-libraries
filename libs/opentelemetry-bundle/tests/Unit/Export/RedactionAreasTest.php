<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Export;

use Generator;
use Keboola\OpenTelemetryBundle\Export\RedactingSpanExporter;
use Keboola\OpenTelemetryBundle\Sdk\ExportSettings;
use Keboola\OpenTelemetryBundle\Tests\Support\ArrayLogWriter;
use Keboola\OpenTelemetryBundle\Tests\Support\ScriptedSpanExporter;
use Keboola\OpenTelemetryBundle\Tests\Support\SetsEnvironment;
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
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

/**
 * Each area of `KBC_OTEL_REDACTION` on its own. Every canary `cnry<area>…` can be caught by the rules of its area
 * only.
 */
class RedactionAreasTest extends TestCase
{
    use SetsEnvironment;

    private const AREAS = ['url', 'error', 'header', 'sql', 'token', 'process'];
    /** The redacted spans of release 0.1.2, with ids and times removed. */
    private const EXPECTED_ON = __DIR__ . '/redaction-on.json';
    private const PDO_SCOPE = 'io.opentelemetry.contrib.php.pdo';
    private const CLIENT_URL = 'https://user:cnryurl0userinfo@hooks.example.com/services/cnryurl1path'
        . '?sig=cnryurl2query';
    private const SERVER_URL = 'https://user:cnryurl4userinfo@api.example.com/hooks/7?token=cnryurl5query&page=2';
    private const PROCESS_ARGS = ['php', 'bin/console', '--password=cnryprocess1args'];

    private ArrayLogWriter $log;
    private ?SpanRecorder $recorder = null;

    protected function setUp(): void
    {
        parent::setUp();
        ExportSettings::reset();
        $this->log = new ArrayLogWriter();
        Logging::setLogWriter($this->log);
    }

    protected function tearDown(): void
    {
        ExportSettings::reset();
        Logging::reset();
        parent::tearDown();
    }

    public static function onProvider(): Generator
    {
        yield 'unset' => [null];
        yield 'on' => ['on'];
        yield 'every area' => [implode(',', self::AREAS)];
        yield 'every area, in another order and case' => [' Process , TOKEN,sql,header,error,url '];
    }

    #[DataProvider('onProvider')]
    public function testEveryAreaGivesTheOutputOfTheRelease012(?string $setting): void
    {
        $payload = $this->export($setting);

        self::assertSame((string) file_get_contents(self::EXPECTED_ON), $payload);
        self::assertSame([], $this->log->records);
    }

    public function testOffExportsTheSpansAsTheyAre(): void
    {
        $payload = $this->export('off');

        self::assertSame(self::normalize($this->spans()), $payload);
        self::assertSame([], $this->log->records);
    }

    public static function areaProvider(): Generator
    {
        foreach (self::AREAS as $area) {
            yield $area => [$area];
        }
    }

    #[DataProvider('areaProvider')]
    public function testOnlyTheAreaThatIsOffLeaks(string $area): void
    {
        $payload = $this->export(implode(',', array_diff(self::AREAS, [$area])));

        self::assertSame([$area], self::leakingAreas($payload));
        self::assertSame([], self::maskedCanaries($payload, $area));
        self::assertSame([], $this->log->records);
    }

    #[DataProvider('areaProvider')]
    public function testOnlyTheAreaThatIsOnMasks(string $area): void
    {
        $payload = $this->export($area);

        self::assertSame(array_values(array_diff(self::AREAS, [$area])), self::leakingAreas($payload));
        self::assertSame(self::canaries($area), self::maskedCanaries($payload, $area));
        self::assertSame([], $this->log->records);
    }

    public function testSqlAloneMasksOnlySql(): void
    {
        $spans = $this->redact('sql');

        $client = self::span($spans, 'GET');
        self::assertSame(self::CLIENT_URL, $client->getAttributes()->get('url.full'));
        self::assertSame('/services/cnryurl1path', $client->getAttributes()->get('url.path'));
        self::assertSame(
            ['Bearer cnryheader0auth'],
            $client->getAttributes()->get('http.request.header.authorization'),
        );
        self::assertSame('Server error: response body cnryerror0status', $client->getStatus()->getDescription());
        self::assertSame(
            'Server error: response body cnryerror1message',
            $client->getEvents()[0]->getAttributes()->get('exception.message'),
        );

        $database = self::span($spans, 'PDOStatement::execute');
        self::assertSame(
            'SELECT * FROM users WHERE password = ? AND id IN (?) /*?*/',
            $database->getAttributes()->get('db.query.text'),
        );
        self::assertSame('[redacted]', $database->getAttributes()->get('db.query.parameter.0'));
        self::assertStringNotContainsString('cnrysql', self::normalize([$database]));

        $internal = self::span($spans, 'import https://user:pw@files.example.com/cnryurl7name');
        self::assertSame('kbc_at_cnrytokenattribute1', $internal->getAttributes()->get('app.token'));

        $resource = $client->getResource()->getAttributes();
        self::assertSame(self::PROCESS_ARGS, $resource->get('process.command_args'));
        self::assertSame('kbc_at_cnrytokenresource01', $resource->get('deployment.note'));

        self::assertSame([], $this->log->records);
    }

    public function testATokenInTheUrlOfAClientSpanIsMaskedWithTheUrlAreaOff(): void
    {
        $this->recorder()->span('GET')
            ->setSpanKind(SpanKind::KIND_CLIENT)
            ->setAttribute('url.full', 'https://hooks.example.com/kbc_at_cnrytokenurl1')
            ->startSpan()
            ->end();

        $span = $this->redactSpans('token', $this->recorded())[0];

        self::assertSame('https://hooks.example.com/[redacted]', $span->getAttributes()->get('url.full'));
    }

    public function testATokenInAStatementIsMaskedWithTheSqlAreaOff(): void
    {
        $this->recorder()->span('PDOStatement::execute', self::PDO_SCOPE)
            ->setSpanKind(SpanKind::KIND_CLIENT)
            ->setAttribute('db.query.text', "SELECT 1 FROM t WHERE token = 'kbc_at_cnrytokensql1'")
            ->startSpan()
            ->end();

        $span = $this->redactSpans('token,url', $this->recorded())[0];

        self::assertSame("SELECT 1 FROM t WHERE token = '[redacted]'", $span->getAttributes()->get('db.query.text'));
    }

    public static function tokenInAnIdentifierProvider(): Generator
    {
        yield 'sql alone keeps it' => ['sql', 'SELECT `kbc_at_cnrytokensql2` FROM t'];
        yield 'sql and token replace it' => ['sql,token', 'SELECT `[redacted]` FROM t'];
        yield 'token alone replaces it' => ['token', 'SELECT `[redacted]` FROM t'];
    }

    #[DataProvider('tokenInAnIdentifierProvider')]
    public function testATokenInAStatementBelongsToTheTokenArea(string $setting, string $expected): void
    {
        $this->recorder()->span('PDOStatement::execute', self::PDO_SCOPE)
            ->setSpanKind(SpanKind::KIND_CLIENT)
            ->setAttribute('db.query.text', 'SELECT `kbc_at_cnrytokensql2` FROM t')
            ->startSpan()
            ->end();

        $span = $this->redactSpans($setting, $this->recorded())[0];

        self::assertSame($expected, $span->getAttributes()->get('db.query.text'));
    }

    public function testAUrlInTheErrorOfAClientSpanIsReducedWithTheErrorAreaOff(): void
    {
        $this->recorder()->span('GET')
            ->setSpanKind(SpanKind::KIND_CLIENT)
            ->startSpan()
            ->setStatus(StatusCode::STATUS_ERROR, 'failed: https://hooks.example.com/cnryurl20path')
            ->end();

        $span = $this->redactSpans('url', $this->recorded())[0];

        self::assertSame('failed: https://hooks.example.com', $span->getStatus()->getDescription());
    }

    public function testAnEchoInTheErrorOfAClientSpanIsMaskedWithTheErrorAreaOff(): void
    {
        $this->recorder()->span('GET')
            ->setSpanKind(SpanKind::KIND_CLIENT)
            ->startSpan()
            ->setStatus(StatusCode::STATUS_ERROR, "Duplicate entry 'cnrysql20dup' for key 'k'")
            ->end();

        $span = $this->redactSpans('sql', $this->recorded())[0];

        self::assertSame("Duplicate entry '?' for key 'k'", $span->getStatus()->getDescription());
    }

    /**
     * The spans of one recording, with a secret for every rule of record 0027.
     *
     * @return list<SpanDataInterface>
     */
    public function spans(): array
    {
        $recorder = $this->recorder();

        $exception = [
            'exception.type' => 'GuzzleHttp\Exception\ServerException',
            'exception.message' => 'Server error: response body cnryerror1message',
            'exception.stacktrace' => "GuzzleHttp.Exception.ServerException: response body cnryerror2trace\n"
                . "\tat GuzzleHttp.Client.request(Client.php:1)\n",
        ];
        $recorder->span('GET', 'io.opentelemetry.contrib.php.guzzle')
            ->setSpanKind(SpanKind::KIND_CLIENT)
            ->setAttributes([
                'http.request.method' => 'GET',
                'url.full' => self::CLIENT_URL,
                'http.url' => self::CLIENT_URL,
                'url.original' => self::CLIENT_URL,
                'url.path' => '/services/cnryurl1path',
                'url.query' => 'sig=cnryurl2query',
                'url.fragment' => 'cnryurl3fragment',
                'http.target' => '/services/cnryurl1path',
                'server.address' => 'hooks.example.com',
                'http.response.status_code' => 500,
                'http.request.header.authorization' => ['Bearer cnryheader0auth'],
                'http.request.header.x-api-key' => ['cnryheader1apikey'],
                'http.response.header.set-cookie' => ['sid=cnryheader2cookie'],
                'http.request.header.accept' => ['application/json'],
            ])
            ->startSpan()
            ->addEvent('exception', $exception)
            ->setStatus(StatusCode::STATUS_ERROR, 'Server error: response body cnryerror0status')
            ->end();

        $recorder->span('PDOStatement::execute', self::PDO_SCOPE)
            ->setSpanKind(SpanKind::KIND_CLIENT)
            ->setAttributes([
                'db.system.name' => 'mysql',
                'db.query.text' => "SELECT * FROM users WHERE password = 'cnrysql0literal' AND id IN (1, 2, 3)"
                    . ' /* cnrysql1comment */',
                'db.query.parameter.0' => 'cnrysql2param',
            ])
            ->startSpan()
            ->addEvent('exception', [
                'exception.type' => 'PDOException',
                'exception.message' => "SQLSTATE[42000]: Syntax error near 'cnrysql4near' at line 1",
                'exception.stacktrace' => "PDOException: Incorrect integer value: 'cnrysql5incorrect' for column 'id'"
                    . "\n\tat PDOStatement.execute(Statement.php:1)\n",
            ])
            ->addEvent('exception', [
                'exception.type' => 'PDOException',
                'exception.message' => "SQLSTATE[HY000]: General error: 'cnrysql6quoted'",
            ])
            ->setStatus(
                StatusCode::STATUS_ERROR,
                "SQLSTATE[23000]: Integrity constraint violation: 1062 Duplicate entry 'cnrysql3dup' for key 'email'",
            )
            ->end();

        $recorder->span('SELECT', 'test')
            ->setSpanKind(SpanKind::KIND_CLIENT)
            ->setAttributes([
                'db.system.name' => 'postgresql',
                'db.statement' => 'SELECT "Name" FROM t WHERE x = $$cnrysql7dollar$$ AND y = 0xC0FFEE',
            ])
            ->startSpan()
            ->end();

        $recorder->span('GET /hooks/{id}', 'io.opentelemetry.contrib.php.symfony')
            ->setSpanKind(SpanKind::KIND_SERVER)
            ->setAttributes([
                'url.full' => self::SERVER_URL,
                'http.url' => self::SERVER_URL,
                'url.original' => self::SERVER_URL,
                'url.query' => 'token=cnryurl5query&page=2',
                'http.target' => '/hooks/7?token=cnryurl5query',
                'http.request.header.cookie' => ['PHPSESSID=cnryheader3session'],
                'http.request.header.user-agent' => ['curl/8'],
                'app.callback' => 'calling https://hooks.example.com/x/cnryurl6intext',
            ])
            ->startSpan()
            ->addEvent('exception', [
                'exception.type' => 'Doctrine\DBAL\Exception\UniqueConstraintViolationException',
                'exception.message' => "Duplicate entry 'cnrysql10dup' for key 'x', query was: INSERT INTO t"
                    . " VALUES ('cnrysql11querywas')",
            ])
            ->addEvent('exception', [
                'exception.type' => 'RuntimeException',
                'exception.message' => 'The token kbc_at_cnrytokenexception1 was refused',
            ])
            ->setStatus(StatusCode::STATUS_ERROR, 'Failed with params ["cnrysql9params"]')
            ->end();

        $parent = SpanContext::createFromRemoteParent(
            '0af7651916cd43dd8448eb211c80319c',
            'b7ad6b7169203331',
            TraceFlags::SAMPLED,
            new TraceState(
                'kbc_at_cnrytokenkey1=v,kbc=kbc_at_cnrytokentracestate1,src=https://user:cnryurl10ts@cdn.example.com/x',
            ),
        );
        $recorder->span('import https://user:pw@files.example.com/cnryurl7name')
            ->setSpanKind(SpanKind::KIND_INTERNAL)
            ->setParent(Context::getRoot()->withContextValue(Span::wrap($parent)))
            ->setAttributes([
                'app.note' => 'see https://user:pw@files.example.com/cnryurl8attr',
                'app.token' => 'kbc_at_cnrytokenattribute1',
                'app.classic' => '123-4567-cnrytokenclassic000000000000000000000000',
                'app.list' => ['a', 'kbc_pat_cnrytokenlist1'],
                'app.count' => 3,
                'app.flag' => true,
            ])
            ->startSpan()
            ->addEvent('fetched https://files.example.com/cnryurl9event', ['app.token' => 'kbc_at_cnrytokenevent1'])
            ->end();

        $linked = SpanContext::create(
            '4bf92f3577b34da6a3ce929d0e0e4736',
            '00f067aa0ba902b7',
            TraceFlags::SAMPLED,
            new TraceState('other=https://cdn.example.com/cnryurl11link,tk=kbc_at_cnrytokenlink1'),
        );
        $recorder->span('jobs process')
            ->setSpanKind(SpanKind::KIND_CONSUMER)
            ->addLink($linked, ['app.token' => 'kbc_at_cnrytokenlinkattr1'])
            ->setAttribute('url.full', 'amqp://user:cnryurl12consumer@broker.example.com/vhost')
            ->startSpan()
            ->end();

        $recorder->span('jobs publish')
            ->setSpanKind(SpanKind::KIND_PRODUCER)
            ->setAttribute('http.request.header.x-auth-token', ['cnryheader4token'])
            ->startSpan()
            ->end();

        return $recorder->finishedSpans();
    }

    /**
     * @param iterable<SpanDataInterface> $spans
     */
    public static function normalize(iterable $spans): string
    {
        $export = json_decode((new SpanConverter())->convert($spans)->serializeToJsonString(), true);

        return json_encode(
            self::withoutIdsAndTimes($export),
            JSON_PRETTY_PRINT | JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE | JSON_THROW_ON_ERROR,
        ) . "\n";
    }

    private static function withoutIdsAndTimes(mixed $value): mixed
    {
        if (!is_array($value)) {
            return $value;
        }
        $kept = [];
        foreach ($value as $key => $item) {
            $ignored = ['traceId', 'spanId', 'parentSpanId', 'startTimeUnixNano', 'endTimeUnixNano', 'timeUnixNano'];
            if (!in_array($key, $ignored, true)) {
                $kept[$key] = self::withoutIdsAndTimes($item);
            }
        }
        // the order of the keys depends on the encoder: the extension protobuf and the library write them differently
        if (!array_is_list($kept)) {
            ksort($kept);
        }

        return $kept;
    }

    private function recorder(): SpanRecorder
    {
        return $this->recorder = new SpanRecorder(ResourceInfo::create(Attributes::create([
            'service.name' => 'demo',
            'process.runtime.name' => 'fpm-fcgi',
            'process.command' => '/index.php?token=cnryprocess0command',
            'process.command_args' => self::PROCESS_ARGS,
            'process.command_line' => 'php bin/console --password=cnryprocess2line',
            'deployment.note' => 'kbc_at_cnrytokenresource01',
            'host.tags' => ['a', 'kbc_at_cnrytokenresource02'],
        ])));
    }

    /**
     * @return list<SpanDataInterface>
     */
    private function recorded(): array
    {
        return $this->recorder?->finishedSpans() ?? [];
    }

    private function export(?string $setting): string
    {
        return self::normalize($this->redact($setting));
    }

    /**
     * @return list<SpanDataInterface>
     */
    private function redact(?string $setting): array
    {
        return $this->redactSpans($setting, $this->spans());
    }

    /**
     * @param list<SpanDataInterface> $spans
     * @return list<SpanDataInterface>
     */
    private function redactSpans(?string $setting, array $spans): array
    {
        if ($setting !== null) {
            $this->setEnvironment('KBC_OTEL_REDACTION', $setting);
        }
        $inner = new ScriptedSpanExporter([true]);
        self::assertTrue(RedactingSpanExporter::wrap($inner)->export($spans)->await());
        self::assertCount(count($spans), $inner->batches[0]);

        return $inner->batches[0];
    }

    /**
     * @param list<SpanDataInterface> $spans
     */
    private static function span(array $spans, string $name): SpanDataInterface
    {
        foreach ($spans as $span) {
            if ($span->getName() === $name) {
                return $span;
            }
        }
        self::fail('No span ' . $name);
    }

    /**
     * @return list<string> the canaries of the area that the spans hold
     */
    private static function canaries(string $area): array
    {
        $canaries = [];
        $unredacted = self::normalize((new self('canaries'))->spans());
        preg_match_all('~cnry' . $area . '[a-z0-9]+~', $unredacted, $matches);
        foreach ($matches[0] as $canary) {
            $canaries[$canary] = true;
        }
        $canaries = array_keys($canaries);
        sort($canaries);

        return $canaries;
    }

    /**
     * @return list<string>
     */
    private static function maskedCanaries(string $payload, string $area): array
    {
        return array_values(array_filter(
            self::canaries($area),
            static fn(string $canary): bool => !str_contains($payload, $canary),
        ));
    }

    /**
     * @return list<string> the areas of which at least one canary is in the payload
     */
    private static function leakingAreas(string $payload): array
    {
        return array_values(array_filter(
            self::AREAS,
            static fn(string $area): bool => str_contains($payload, 'cnry' . $area),
        ));
    }
}
