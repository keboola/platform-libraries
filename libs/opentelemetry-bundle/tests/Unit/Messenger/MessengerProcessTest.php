<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Messenger;

use Generator;
use Keboola\OpenTelemetryBundle\Tests\Support\Collector;
use Keboola\OpenTelemetryBundle\Tests\Support\Messenger\Batched;
use Keboola\OpenTelemetryBundle\Tests\Support\Messenger\Ping;
use Keboola\OpenTelemetryBundle\Tests\Support\PhpProcess;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Symfony\Component\Filesystem\Filesystem;

/**
 * An application with Messenger and the package, as a service runs it: the SDK set up from the environment, the
 * instrumentation of contrib on, messenger:consume of FrameworkBundle, and an OTLP collector.
 *
 * @phpstan-type Span array{
 *     name: string,
 *     kind: string,
 *     scope: string,
 *     traceId: string,
 *     spanId: string,
 *     parentSpanId: string,
 *     attributes: array<string, mixed>,
 * }
 */
class MessengerProcessTest extends TestCase
{
    private string $database;
    private Collector $collector;

    protected function setUp(): void
    {
        parent::setUp();

        $this->database = sys_get_temp_dir() . '/messenger-' . bin2hex(random_bytes(6)) . '.sqlite';
        $this->collector = new Collector();
    }

    protected function tearDown(): void
    {
        (new Filesystem())->remove($this->database);

        parent::tearDown();
    }

    public static function linkingTransportProvider(): Generator
    {
        yield 'in-memory, PHP serializer' => ['in-memory', 'php'];
        yield 'in-memory, Symfony Serializer (JSON)' => ['in-memory', 'json'];
        yield 'Doctrine, PHP serializer' => ['doctrine', 'php'];
        yield 'Doctrine, Symfony Serializer (JSON)' => ['doctrine', 'json'];
        // the transport keeps the headers, whatever the serializer of the application does with them
        yield 'Doctrine, serializer that ignores headers and stamps' => ['doctrine', 'dropping'];
        yield 'in-memory, with the console instrumentation of contrib' => ['in-memory', 'php', true];
    }

    #[DataProvider('linkingTransportProvider')]
    public function testAMessageContinuesTheTraceOfItsProducer(
        string $transport,
        string $serializer,
        bool $contribConsole = false,
    ): void {
        $result = $this->produceAndConsume($transport, $serializer, ['hello'], contribConsole: $contribConsole);

        self::assertSame(['hello'], $result['handled']);
        $request = $this->span('request hello');
        // the span suppression of the package leaves no SEND span inside a DISPATCH span
        $dispatch = $this->span('DISPATCH ' . Ping::class);
        $consume = $this->span('CONSUME ' . Ping::class);
        self::assertSame($request['traceId'], $dispatch['traceId']);
        self::assertSame($request['traceId'], $consume['traceId']);
        self::assertSame($dispatch['spanId'], $consume['parentSpanId']);
        self::assertSame($consume['spanId'], $this->span('work hello')['parentSpanId']);
        self::assertSame(
            [],
            $this->spansOfScope('keboola.opentelemetry_bundle.console'),
            'with the switch off, a consumer has no root span of its command',
        );
        if ($transport === 'doctrine') {
            // the acknowledgement runs in the context of the message: a client span with a remote parent is kept
            $acknowledgements = array_values(array_filter(
                $this->spansOfScope('io.opentelemetry.contrib.php.pdo'),
                static fn(array $span): bool => is_string($span['attributes']['db.query.text'] ?? null)
                    && str_contains($span['attributes']['db.query.text'], 'DELETE FROM messenger_messages'),
            ));
            self::assertCount(1, $acknowledgements);
            self::assertSame($dispatch['spanId'], $acknowledgements[0]['parentSpanId']);
        }
    }

    #[DataProvider('transportProvider')]
    public function testWithTheSwitchUnsetTheConsumerHasNoRootAndEachMessageStartsATraceOfItsOwn(
        string $transport,
    ): void {
        $messages = ['one', 'two', 'three'];

        $result = $this->produceAndConsume(
            $transport,
            'php',
            $messages,
            producerPropagation: false,
            traceCli: null,
        );

        self::assertSame($messages, $result['handled']);
        self::assertSame([], $this->spansOfScope('keboola.opentelemetry_bundle.console'));
        $consumes = $this->spans('CONSUME ' . Ping::class, 3);
        self::assertSame(['', '', ''], array_column($consumes, 'parentSpanId'));
        self::assertCount(3, array_unique(array_column($consumes, 'traceId')));
    }

    #[DataProvider('transportProvider')]
    public function testWithCliTracingOnEachMessageWithoutHeadersStartsATraceOfItsOwn(string $transport): void
    {
        $messages = ['one', 'two', 'three'];

        $result = $this->produceAndConsume($transport, 'php', $messages, producerPropagation: false, traceCli: true);

        self::assertSame($messages, $result['handled']);
        $command = $this->onlySpanOfTheCommandTrace();
        $consumes = $this->spans('CONSUME ' . Ping::class, 3);
        self::assertSame(['', '', ''], array_column($consumes, 'parentSpanId'));
        $traces = array_column($consumes, 'traceId');
        self::assertCount(3, array_unique($traces));
        self::assertNotContains($command['traceId'], $traces);
        foreach ($messages as $index => $message) {
            self::assertSame($consumes[$index]['spanId'], $this->span('work ' . $message)['parentSpanId']);
        }
    }

    #[DataProvider('transportProvider')]
    public function testWithCliTracingOnEachMessageContinuesTheTraceOfItsSender(string $transport): void
    {
        $messages = ['one', 'two', 'three'];

        $result = $this->produceAndConsume($transport, 'php', $messages, traceCli: true);

        self::assertSame($messages, $result['handled']);
        $this->onlySpanOfTheCommandTrace();
        $consumes = array_column($this->spans('CONSUME ' . Ping::class, 3), null, 'traceId');
        $dispatches = array_column($this->spans('DISPATCH ' . Ping::class, 3), null, 'traceId');
        foreach ($messages as $message) {
            $trace = $this->span('request ' . $message)['traceId'];
            self::assertSame($dispatches[$trace]['spanId'], $consumes[$trace]['parentSpanId'], $message);
        }
    }

    public static function messengerSettingsProvider(): Generator
    {
        yield 'no propagation' => [true, false];
        yield 'no units' => [false, true];
        yield 'both off' => [false, false];
    }

    #[DataProvider('messengerSettingsProvider')]
    public function testWithCliTracingOnNoSettingOfMessengerLetsAWorkerJoinTheTraceOfTheCommand(
        bool $units,
        bool $propagation,
    ): void {
        $messages = ['one', 'two', 'three'];

        // without headers, and through Doctrine, which queries its database to poll
        $result = $this->produceAndConsume(
            'doctrine',
            'php',
            $messages,
            producerPropagation: false,
            consumerPropagation: $propagation,
            traceCli: true,
            consumerUnits: $units,
        );

        self::assertSame($messages, $result['handled']);
        $command = $this->onlySpanOfTheCommandTrace();
        $consumes = $this->spans('CONSUME ' . Ping::class, 3);
        self::assertSame(['', '', ''], array_column($consumes, 'parentSpanId'));
        $traces = array_column($consumes, 'traceId');
        self::assertCount(3, array_unique($traces));
        self::assertNotContains($command['traceId'], $traces);
        self::assertNotSame([], $this->spansOfScope('io.opentelemetry.contrib.php.pdo'));
    }

    public function testWithCliTracingOnThePollingBetweenMessagesStaysOutOfTheTraceOfTheCommand(): void
    {
        // the Doctrine transport queries its database in every run, an idle one too
        $this->produceAndConsume('doctrine', 'php', [], traceCli: true);

        $command = $this->onlySpanOfTheCommandTrace();
        $queries = array_values(array_filter(
            $this->collector->spans(),
            static fn(array $span): bool => $span['scope'] === 'io.opentelemetry.contrib.php.pdo',
        ));
        self::assertNotContains($command['traceId'], array_column($queries, 'traceId'));
        // every poll query is a root client span, failed or not, and none of them is exported (record 0043)
        self::assertSame([], $queries);
    }

    /**
     * @return Span the root span of messenger:consume, alone in its trace
     */
    private function onlySpanOfTheCommandTrace(): array
    {
        $console = $this->spansOfScope('keboola.opentelemetry_bundle.console');
        self::assertCount(1, $console);
        self::assertSame('messenger:consume', $console[0]['name']);
        self::assertSame('', $console[0]['parentSpanId']);
        $trace = array_filter(
            $this->collector->spans(),
            static fn(array $span): bool => $span['traceId'] === $console[0]['traceId'],
        );
        self::assertSame(['messenger:consume'], array_column($trace, 'name'));

        return $console[0];
    }

    public static function unlinkedProvider(): Generator
    {
        yield 'propagation off' => ['in-memory', false, false];
        yield 'Doctrine, producer without the propagation' => ['doctrine', false, true];
        yield 'Doctrine, consumer without the propagation' => ['doctrine', true, false];
        yield 'transport that sends only the body' => ['body-only', true, true];
    }

    #[DataProvider('unlinkedProvider')]
    public function testAMessageWithoutContextStartsATrace(string $transport, bool $producer, bool $consumer): void
    {
        $result = $this->produceAndConsume($transport, 'php', ['hello'], $producer, $consumer);

        self::assertSame(['hello'], $result['handled']);
        $consume = $this->span('CONSUME ' . Ping::class);
        self::assertSame('', $consume['parentSpanId']);
        self::assertNotSame($this->span('request hello')['traceId'], $consume['traceId']);
    }

    public static function transportProvider(): Generator
    {
        yield 'in-memory' => ['in-memory'];
        yield 'Doctrine' => ['doctrine'];
    }

    #[DataProvider('transportProvider')]
    public function testARetryStaysInTheTraceOfTheProducer(string $transport): void
    {
        $result = $this->produceAndConsume($transport, 'php', ['fail-once']);

        self::assertSame(['fail-once', 'fail-once'], $result['handled']);
        $dispatch = $this->span('DISPATCH ' . Ping::class);
        $retry = $this->span('SEND ' . Ping::class);
        [$first, $second] = $this->spans('CONSUME ' . Ping::class, 2);
        self::assertSame($dispatch['spanId'], $first['parentSpanId']);
        self::assertSame($dispatch['spanId'], $retry['parentSpanId']);
        self::assertSame($retry['spanId'], $second['parentSpanId']);
        self::assertSame(
            [$this->span('request fail-once')['traceId']],
            array_values(array_unique(array_column([$dispatch, $retry, $first, $second], 'traceId'))),
        );
    }

    public function testTheFailureTransportStaysInTheTraceOfTheProducer(): void
    {
        // fails, fails when retried, and succeeds from the failure transport
        $result = $this->produceAndConsume('in-memory', 'php', ['fail-twice']);

        self::assertSame(['fail-twice', 'fail-twice', 'fail-twice'], $result['handled']);
        $dispatch = $this->span('DISPATCH ' . Ping::class);
        // the retry, then the send to the failure transport
        [$retry, $failure] = $this->spans('SEND ' . Ping::class, 2);
        $consumes = $this->spans('CONSUME ' . Ping::class, 3);
        self::assertSame($dispatch['spanId'], $retry['parentSpanId']);
        self::assertSame($retry['spanId'], $failure['parentSpanId']);
        self::assertSame($failure['spanId'], $consumes[2]['parentSpanId']);
        self::assertSame($dispatch['traceId'], $consumes[2]['traceId']);
    }

    public function testEachMessageOfABatchIsRetriedInItsOwnTrace(): void
    {
        // three full batches with the two retries, because versions of Messenger differ in when they flush a batch
        // that is not full; Doctrine, because the in-memory transport delivers a message again while a batch holds it
        $messages = ['batch-1', 'batch-fail-once-2', 'batch-3', 'batch-4', 'batch-fail-once-5', 'batch-6', 'batch-7'];

        $result = $this->produceAndConsume('doctrine', 'php', $messages);

        self::assertCount(9, $result['handled']);
        // the two retries
        $this->spans('SEND ' . Batched::class, 2);
        self::assertNotContains(false, $result['restoredBeforeUnitEnd']);
        foreach (['batch-fail-once-2', 'batch-fail-once-5'] as $message) {
            $this->assertRetriedInItsTrace($message, Batched::class);
        }
    }

    public static function workerBusProvider(): Generator
    {
        yield 'worker that dispatches through the routing bus' => [false];
        yield 'worker with --bus' => [true];
    }

    #[DataProvider('workerBusProvider')]
    public function testTheSpanOfAReceivedMessageGetsTheAttributesOfMessaging(bool $busOption): void
    {
        // fails, fails when retried, and succeeds from the failure transport
        $result = $this->produceAndConsume('in-memory', 'php', ['fail-twice'], busOption: $busOption);

        self::assertSame(['fail-twice', 'fail-twice', 'fail-twice'], $result['handled']);
        $consumes = $this->spans('CONSUME ' . Ping::class, 3);
        // the transport is in memory: no broker, and so no system
        $attributes = static fn(string $transport): array => [
            'messaging.operation.type' => 'process',
            'messaging.operation.name' => 'process',
            'messaging.destination.name' => $transport,
        ];
        self::assertSame(
            [$attributes('async'), $attributes('async'), $attributes('failed')],
            array_map($this->messagingAttributes(...), $consumes),
        );
        $others = array_filter(
            $this->collector->spans(),
            static fn(array $span): bool => !str_starts_with($span['name'], 'CONSUME '),
        );
        self::assertNotSame([], $others);
        foreach ($others as $span) {
            self::assertSame([], $this->messagingAttributes($span), $span['name']);
        }
    }

    public function testAConsumerExportsOnceForEachMessage(): void
    {
        $messages = array_map(
            static fn(int $number): string => ($number % 5 === 0 ? 'fail-once-' : 'message-') . $number,
            range(1, 40),
        );

        $result = $this->produceAndConsume('in-memory', 'php', $messages);

        // 40 messages and 8 retries, then the idle runs, which export nothing
        self::assertCount(48, $result['handled']);
        self::assertCount(48 + 3, $result['restored']);
        self::assertNotContains(false, $result['restoredBeforeUnitEnd']);
        // one export of the producer, then one of each message
        self::assertCount(1 + 48, $this->collector->requestPaths());
        $this->spans('CONSUME ' . Ping::class, 48);
    }

    public function testNoScopeStaysFromOneMessageToTheNext(): void
    {
        $messages = array_map(
            static fn(int $number): string => match ($number % 4) {
                0 => 'leak-' . $number,
                1 => 'fail-once-' . $number,
                2 => 'leak-fail-once-' . $number,
                default => 'message-' . $number,
            },
            range(1, 40),
        );

        $result = $this->produceAndConsume('in-memory', 'php', $messages);

        self::assertCount(60, $result['handled']);
        self::assertContains(false, $result['restoredBeforeUnitEnd'], 'the handler leaks scopes');
        // produceAndConsume() checks that nothing is left after each message
        foreach (['fail-once-1', 'leak-fail-once-2', 'fail-once-37', 'leak-fail-once-38'] as $message) {
            $this->assertRetriedInItsTrace($message, Ping::class);
        }
    }

    /**
     * @param class-string $class
     */
    private function assertRetriedInItsTrace(string $message, string $class): void
    {
        $trace = $this->span('request ' . $message)['traceId'];
        $inTrace = fn(string $name): array => array_values(array_filter(
            $this->collector->spans(),
            static fn(array $span): bool => $span['name'] === $name && $span['traceId'] === $trace,
        ));
        $dispatches = $inTrace('DISPATCH ' . $class);
        $retries = $inTrace('SEND ' . $class);
        self::assertCount(1, $dispatches, 'the send of ' . $message);
        self::assertCount(1, $retries, 'the retry of ' . $message);
        self::assertSame($dispatches[0]['spanId'], $retries[0]['parentSpanId']);
    }

    /**
     * @param list<string> $messages
     * @return array{handled: array<mixed>, restored: array<mixed>, restoredBeforeUnitEnd: array<mixed>}
     */
    private function produceAndConsume(
        string $transport,
        string $serializer,
        array $messages,
        bool $producerPropagation = true,
        bool $consumerPropagation = true,
        bool $contribConsole = false,
        ?bool $traceCli = false,
        bool $consumerUnits = true,
        bool $busOption = false,
    ): array {
        $dsn = match ($transport) {
            'in-memory' => 'in-memory://?serialize=true',
            'body-only' => 'body-only://',
            default => 'sqlite-test://' . $this->database,
        };
        // only a database is shared by two processes
        $runs = $transport === 'doctrine'
            ? [['produce', $producerPropagation, true], ['consume', $consumerPropagation, $consumerUnits]]
            : [['produce,consume', $producerPropagation && $consumerPropagation, $consumerUnits]];
        foreach ($runs as [$actions, $propagation, $units]) {
            $process = PhpProcess::run('messenger', [
                'OTEL_PHP_AUTOLOAD_ENABLED' => 'true',
                'OTEL_SERVICE_NAME' => 'test',
                'OTEL_EXPORTER_OTLP_ENDPOINT' => $this->collector->url(),
                // a slow test machine must not pause the export
                'OTEL_EXPORTER_OTLP_TIMEOUT' => '5000',
                'MESSENGER_ACTIONS' => $actions,
                'MESSENGER_MESSAGES' => implode(',', $messages),
                'MESSENGER_DSN' => $dsn,
                'MESSENGER_SERIALIZER' => $serializer,
                'MESSENGER_SETTINGS' => (string) json_encode(['propagation' => $propagation, 'enabled' => $units]),
            ] + ($traceCli === null ? [] : ['KBC_OTEL_TRACE_CLI' => $traceCli ? 'on' : 'off'])
                + ($contribConsole ? ['MESSENGER_CONTRIB_CONSOLE' => '1'] : [])
                + ($busOption ? ['MESSENGER_BUS' => '1'] : []), ['zend.assertions=1']);

            self::assertSame(0, $process->exitCode, $process->output . $process->errorOutput);
            // neither PHP nor the SDK, and so no scope that was detached out of order, nor a unit of work
            foreach (['Notice', 'Warning:', 'Fatal', 'Scope::detach', 'a unit of work began'] as $complaint) {
                self::assertStringNotContainsString($complaint, $process->errorOutput);
            }
        }

        $result = $process->result();
        if (!isset($result['exitCode'])) {
            self::fail('The consumer did not run');
        }
        self::assertSame(0, $result['exitCode']);
        self::assertTrue($result['scopeRestored']);
        self::assertNotContains(false, (array) $result['restored']);
        self::assertNotContains(false, (array) $result['outcomes']);

        return [
            'handled' => (array) ($result['handled'] ?? null),
            'restored' => (array) $result['restored'],
            'restoredBeforeUnitEnd' => (array) ($result['restoredBeforeUnitEnd'] ?? null),
        ];
    }

    /**
     * @param Span $span
     * @return array<string, mixed>
     */
    private function messagingAttributes(array $span): array
    {
        return array_filter(
            $span['attributes'],
            static fn(string $key): bool => str_starts_with($key, 'messaging.'),
            ARRAY_FILTER_USE_KEY,
        );
    }

    /**
     * @param non-empty-string $name
     * @return Span the only span of the name
     */
    private function span(string $name): array
    {
        return $this->spans($name, 1)[0];
    }

    /**
     * @return list<Span> the spans of the name, in the order of their export
     */
    private function spans(string $name, int $count): array
    {
        $spans = array_values(array_filter(
            $this->collector->spans(),
            static fn(array $span): bool => $span['name'] === $name,
        ));
        self::assertCount($count, $spans, sprintf(
            'spans "%s" among: %s',
            $name,
            implode(', ', $this->collector->spanNames()),
        ));

        return $spans;
    }

    /**
     * @return list<Span>
     */
    private function spansOfScope(string $scope): array
    {
        return array_values(array_filter(
            $this->collector->spans(),
            static fn(array $span): bool => $span['scope'] === $scope,
        ));
    }
}
