<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Tracing;

use ArrayObject;
use Fiber;
use Keboola\OpenTelemetryBundle\Tests\Support\ArrayLogWriter;
use Keboola\OpenTelemetryBundle\Tests\Support\RecordsGlobalSpans;
use Keboola\OpenTelemetryBundle\Tests\Support\Traced\Dispatcher;
use Keboola\OpenTelemetryBundle\Tests\Support\Traced\Handler;
use Keboola\OpenTelemetryBundle\Tests\Support\Traced\HandlerInterface;
use Keboola\OpenTelemetryBundle\Tracing\Spans;
use OpenTelemetry\API\Behavior\Internal\Logging;
use OpenTelemetry\API\Instrumentation\Configurator;
use OpenTelemetry\API\Trace\Span;
use OpenTelemetry\API\Trace\SpanInterface;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\API\Trace\StatusCode;
use OpenTelemetry\Context\Context;
use OpenTelemetry\SDK\Common\Time\ClockFactory;
use OpenTelemetry\SDK\Trace\ImmutableSpan;
use OpenTelemetry\SDK\Trace\SpanExporter\InMemoryExporter;
use OpenTelemetry\SDK\Trace\SpanProcessor\BatchSpanProcessor;
use OpenTelemetry\SDK\Trace\TracerProvider;
use PHPUnit\Framework\TestCase;
use RuntimeException;
use Throwable;

class SpansTest extends TestCase
{
    use RecordsGlobalSpans;

    public function testMakesAChildSpanNamedByTheCallbackForEachCall(): void
    {
        Spans::traceMethod(
            Dispatcher::class,
            'named',
            static function (mixed $object, array $params): array {
                self::assertIsString($params[0]);

                return ['name' => 'process ' . $params[0], 'attributes' => ['my-app.event' => $params[0]]];
            },
        );
        $parent = $this->recorder->span('parent')->startSpan();
        $scope = Context::storage()->attach($parent->storeInContext(Context::getCurrent()));

        $dispatcher = new Dispatcher();
        $result = $dispatcher->named('job.created');
        self::assertSame('handled job.deleted', $dispatcher->named('job.deleted'));
        self::assertSame($parent, Span::getCurrent());
        $scope->detach();
        $parent->end();

        self::assertSame('handled job.created', $result);
        self::assertSame(['process job.created', 'process job.deleted', 'parent'], $this->spanNames());
        $span = $this->spansByName()['process job.created'];
        self::assertSame(SpanKind::KIND_INTERNAL, $span->getKind());
        self::assertSame($parent->getContext()->getSpanId(), $span->getParentSpanId());
        self::assertSame(['my-app.event' => 'job.created'], $span->getAttributes()->toArray());
        self::assertSame(StatusCode::STATUS_UNSET, $span->getStatus()->getCode());
        self::assertSame('keboola.opentelemetry_bundle.trace_method', $span->getInstrumentationScope()->getName());
    }

    public function testUsesTheKindOfTheCallback(): void
    {
        Spans::traceMethod(
            Dispatcher::class,
            'withKind',
            static fn(): array => ['name' => 'consume', 'kind' => SpanKind::KIND_CONSUMER],
        );

        (new Dispatcher())->withKind();

        self::assertSame(SpanKind::KIND_CONSUMER, $this->spansByName()['consume']->getKind());
    }

    public function testMakesNoSpanForACallTheCallbackDeclines(): void
    {
        Spans::traceMethod(
            Dispatcher::class,
            'recurse',
            static function (mixed $object, array $params): ?array {
                self::assertIsInt($params[0]);

                return $params[0] % 2 === 0 ? ['name' => 'depth ' . $params[0]] : null;
            },
        );

        (new Dispatcher())->recurse(4);

        self::assertSame(['depth 0', 'depth 2', 'depth 4'], $this->spanNames());
        $spans = $this->spansByName();
        self::assertSame($spans['depth 4']->getSpanId(), $spans['depth 2']->getParentSpanId());
        self::assertSame($spans['depth 2']->getSpanId(), $spans['depth 0']->getParentSpanId());
    }

    public function testRecordsAnExceptionFailsTheSpanAndRethrows(): void
    {
        Spans::traceMethod(Dispatcher::class, 'fails', static fn(): array => ['name' => 'fails']);
        $error = new RuntimeException('the import failed');

        try {
            (new Dispatcher())->fails($error);
            self::fail('The exception was swallowed');
        } catch (RuntimeException $caught) {
            self::assertSame($error, $caught);
        }

        $span = $this->spansByName()['fails'];
        self::assertSame(StatusCode::STATUS_ERROR, $span->getStatus()->getCode());
        self::assertSame('the import failed', $span->getStatus()->getDescription());
        self::assertExceptionEvent($span, 'the import failed');
        self::assertFalse(Span::getCurrent()->getContext()->isValid());
    }

    public function testKeepsTheStatusForAnExceptionThatIsNoError(): void
    {
        Spans::traceMethod(
            Dispatcher::class,
            'failsAsExpected',
            static fn(): array => ['name' => 'expected'],
            isError: static fn(Throwable $error): bool => !$error instanceof RuntimeException,
        );

        try {
            (new Dispatcher())->failsAsExpected(new RuntimeException('not found'));
        } catch (RuntimeException) {
        }

        $span = $this->spansByName()['expected'];
        self::assertSame(StatusCode::STATUS_UNSET, $span->getStatus()->getCode());
        self::assertExceptionEvent($span, 'not found');
    }

    public function testFailsTheSpanWhenTheErrorCheckThrows(): void
    {
        Spans::traceMethod(
            Dispatcher::class,
            'failsWithBrokenCheck',
            static fn(): array => ['name' => 'broken check'],
            isError: static fn(): bool => throw new RuntimeException('broken callback'),
        );

        try {
            (new Dispatcher())->failsWithBrokenCheck(new RuntimeException('real'));
        } catch (RuntimeException $caught) {
            self::assertSame('real', $caught->getMessage());
        }

        self::assertSame('real', $this->spansByName()['broken check']->getStatus()->getDescription());
    }

    public function testGivesTheEndCallbackTheCallAndItsResult(): void
    {
        /** @var ArrayObject<int, mixed> $seen */
        $seen = new ArrayObject();
        $onEnd = static function (
            SpanInterface $span,
            mixed $object,
            array $params,
            mixed $returnValue,
            ?Throwable $exception,
        ) use ($seen): void {
            $seen->append([$object, $params, $returnValue, $exception]);
            $span->setAttribute('my-app.done', true);
        };
        Spans::traceMethod(Dispatcher::class, 'observed', static fn(): array => ['name' => 'observed'], $onEnd);
        Spans::traceMethod(
            Dispatcher::class,
            'observedAndFails',
            static fn(): array => ['name' => 'observed failure'],
            $onEnd,
        );
        $dispatcher = new Dispatcher();
        $error = new RuntimeException('failed');

        self::assertSame('cba', $dispatcher->observed('abc'));
        try {
            $dispatcher->observedAndFails($error);
        } catch (RuntimeException) {
        }

        self::assertSame(
            [[$dispatcher, ['abc'], 'cba', null], [$dispatcher, [$error], null, $error]],
            $seen->getArrayCopy(),
        );
        self::assertTrue($this->spansByName()['observed']->getAttributes()->get('my-app.done'));
    }

    public function testEndsTheSpanWhenTheEndCallbackThrows(): void
    {
        Spans::traceMethod(
            Dispatcher::class,
            'brokenOnEnd',
            static fn(): array => ['name' => 'broken end'],
            static fn() => throw new RuntimeException('broken callback'),
        );

        self::assertSame(1, (new Dispatcher())->brokenOnEnd());
        self::assertSame(['broken end'], $this->spanNames());
        self::assertFalse(Span::getCurrent()->getContext()->isValid());
    }

    public function testLetsTheCallRunWhenTheStartCallbackThrowsAndWarnsOnce(): void
    {
        $log = new ArrayLogWriter();
        Logging::setLogWriter($log);
        Spans::traceMethod(
            Dispatcher::class,
            'aroundBrokenOnStart',
            static fn(): array => ['name' => 'outer'],
        );
        Spans::traceMethod(
            Dispatcher::class,
            'brokenOnStart',
            static fn() => throw new RuntimeException('SECRET-CANARY'),
        );
        $dispatcher = new Dispatcher();

        try {
            $dispatcher->aroundBrokenOnStart(static function () use ($dispatcher): void {
                self::assertSame('done', $dispatcher->brokenOnStart(static fn() => null));
                // the span of the outer call must not have ended with the inner call
                self::assertTrue(Span::getCurrent()->isRecording());
                self::assertSame('done', $dispatcher->brokenOnStart(static fn() => null));
            });
        } finally {
            Logging::reset();
        }

        self::assertSame(['outer'], $this->spanNames());
        self::assertSame(['warning'], array_column($log->records, 'level'));
        $message = $log->records[0]['message'];
        self::assertIsString($message);
        self::assertStringContainsString(Dispatcher::class . '::brokenOnStart', $message);
        self::assertStringContainsString(RuntimeException::class, $message);
        self::assertStringNotContainsString('SECRET-CANARY', (string) json_encode($log->records));
    }

    public function testDetachesOnlyItsOwnScopeWhenTheMethodLeaksOne(): void
    {
        Spans::traceMethod(Dispatcher::class, 'leaks', static fn(): array => ['name' => 'leaking']);
        $before = Context::storage()->scope();

        (new Dispatcher())->leaks();

        // the span of the method ended, the leaked one did not, and its scope is still there
        self::assertSame(['leaking'], $this->spanNames());
        $leaked = Span::getCurrent();
        self::assertTrue($leaked->isRecording());
        Context::storage()->scope()?->detach();
        self::assertSame($before, Context::storage()->scope());
        $leaked->end();
        self::assertSame(
            $this->spansByName()['leaking']->getSpanId(),
            $this->spansByName()['leaked']->getParentSpanId(),
        );
    }

    public function testTracesPrivateAndStaticMethods(): void
    {
        /** @var ArrayObject<int, mixed> $targets */
        $targets = new ArrayObject();
        $onStart = static function (mixed $object) use ($targets): array {
            $targets->append($object);

            return ['name' => 'call ' . count($targets)];
        };
        Spans::traceMethod(Dispatcher::class, 'hidden', $onStart);
        Spans::traceMethod(Dispatcher::class, 'aStatic', $onStart);
        $dispatcher = new Dispatcher();

        self::assertSame(2, $dispatcher->callsPrivate());
        Dispatcher::aStatic();

        self::assertSame(['call 1', 'call 2'], $this->spanNames());
        self::assertSame([$dispatcher, Dispatcher::class], $targets->getArrayCopy());
    }

    public function testTracesTheImplementationsOfAnInterfaceMethod(): void
    {
        Spans::traceMethod(HandlerInterface::class, 'handle', static fn(): array => ['name' => 'handle']);

        (new Handler())->handle('message');

        self::assertSame(['handle'], $this->spanNames());
    }

    public function testExportsAtTheEndOfTheSpanWhenAsked(): void
    {
        /** @var ArrayObject<int, ImmutableSpan> $exported */
        $exported = new ArrayObject();
        $tracerProvider = new TracerProvider(
            new BatchSpanProcessor(new InMemoryExporter($exported), ClockFactory::getDefault()),
        );
        $scope = Context::storage()->attach(
            Configurator::create()->withTracerProvider($tracerProvider)->storeInContext(),
        );
        Spans::traceMethod(Dispatcher::class, 'flushed', static fn(): array => ['name' => 'unit'], flushOnEnd: true);

        (new Dispatcher())->flushed();
        $count = count($exported);
        $scope->detach();

        self::assertSame(1, $count);
    }

    public function testTracesAMethodThatReturnsByReference(): void
    {
        Spans::traceMethod(Dispatcher::class, 'rows', static fn(): array => ['name' => 'rows']);
        $dispatcher = new Dispatcher();
        $outer = $this->recorder->span('outer')->startSpan();
        $scope = Context::storage()->attach($outer->storeInContext(Context::getCurrent()));

        $rows = &$dispatcher->rows();
        $rows[] = 'row';
        self::assertSame($outer, Span::getCurrent());
        $scope->detach();
        $outer->end();

        self::assertSame(['row'], $dispatcher->storedRows());
        self::assertSame(['rows', 'outer'], $this->spanNames());
    }

    public function testEndsTheSpanOfAFiberThatIsDestroyedWhileSuspended(): void
    {
        Spans::traceMethod(Dispatcher::class, 'abandoned', static fn(): array => ['name' => 'abandoned']);
        // the context holds the tracer provider of the test
        $context = Context::getCurrent();
        $fiber = new Fiber(static function () use ($context): void {
            $scope = Context::storage()->attach($context);
            try {
                (new Dispatcher())->abandoned();
            } finally {
                $scope->detach();
            }
        });
        $fiber->start();

        unset($fiber);

        self::assertSame(['abandoned'], $this->spanNames());
        self::assertSame(StatusCode::STATUS_UNSET, $this->spansByName()['abandoned']->getStatus()->getCode());
    }

    public function testIgnoresASecondRegistrationForTheSameMethod(): void
    {
        // as an application does whose kernel boots again in the same process
        Spans::traceMethod(Dispatcher::class, 'registeredTwice', static fn(): array => ['name' => 'first']);
        Spans::traceMethod('\\' . Dispatcher::class, 'REGISTEREDTWICE', static fn(): array => ['name' => 'second']);

        (new Dispatcher())->registeredTwice();

        self::assertSame(['first'], $this->spanNames());
    }

    public function testEndsTheSpanOfEachFiber(): void
    {
        Spans::traceMethod(
            Dispatcher::class,
            'suspends',
            static function (mixed $object, array $params): array {
                self::assertIsString($params[0]);
                self::assertNotSame('', $params[0]);

                return ['name' => $params[0]];
            },
        );
        $dispatcher = new Dispatcher();
        // the context holds the tracer provider of the test
        $context = Context::getCurrent();
        $work = static function (string $name) use ($dispatcher, $context): void {
            // a fiber has to set up its context itself, or OpenTelemetry warns
            $scope = Context::storage()->attach($context);
            $dispatcher->suspends($name);
            $scope->detach();
        };
        $first = new Fiber(static fn() => $work('first'));
        $second = new Fiber(static fn() => $work('second'));

        $first->start();
        $second->start();
        $first->resume();
        $afterFirst = $this->spanNames();
        $second->resume();

        self::assertSame(['first'], $afterFirst);
        self::assertSame(['first', 'second'], $this->spanNames());
    }

    private static function assertExceptionEvent(ImmutableSpan $span, string $message): void
    {
        self::assertCount(1, $span->getEvents());
        self::assertSame('exception', $span->getEvents()[0]->getName());
        self::assertSame($message, $span->getEvents()[0]->getAttributes()->get('exception.message'));
    }
}
