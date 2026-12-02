<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Tracing;

use ArrayObject;
use Fiber;
use Keboola\OpenTelemetryBundle\Tests\Support\RecordsGlobalSpans;
use Keboola\OpenTelemetryBundle\Tests\Support\Traced\BaseStep;
use Keboola\OpenTelemetryBundle\Tests\Support\Traced\Dispatcher;
use Keboola\OpenTelemetryBundle\Tests\Support\Traced\Hooked;
use Keboola\OpenTelemetryBundle\Tests\Support\Traced\Import;
use Keboola\OpenTelemetryBundle\Tests\Support\Traced\Job;
use Keboola\OpenTelemetryBundle\Tests\Support\Traced\OverridingStep;
use Keboola\OpenTelemetryBundle\Tracing\Spans;
use OpenTelemetry\API\Instrumentation\WithSpan;
use OpenTelemetry\API\Trace\Span;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\API\Trace\StatusCode;
use OpenTelemetry\Context\Context;
use PHPUnit\Framework\TestCase;
use ReflectionClass;
use RuntimeException;
use stdClass;

use function Keboola\OpenTelemetryBundle\Tests\Support\Traced\tracedFunction;
use function Keboola\OpenTelemetryBundle\Tests\Support\Traced\tracedGenerator;
use function OpenTelemetry\Instrumentation\hook;

/**
 * #[WithSpan] with the handlers of the package, which Composer has set when it loaded the package.
 */
class WithSpanTest extends TestCase
{
    use RecordsGlobalSpans;

    public static function setUpBeforeClass(): void
    {
        // the package sets the handlers and turns the attributes on only for a process with tracing on, which
        // PHPUnit is not
        ini_set('opentelemetry.attr_pre_handler_function', 'Keboola\\OpenTelemetryBundle\\Tracing\\withSpanPre');
        ini_set('opentelemetry.attr_post_handler_function', 'Keboola\\OpenTelemetryBundle\\Tracing\\withSpanPost');
        ini_set('opentelemetry.attr_hooks_enabled', '1');
        require_once __DIR__ . '/../../Support/Traced/functions.php';
    }

    public function testMakesAChildSpanNamedAfterTheMethod(): void
    {
        $parent = $this->recorder->span('parent')->startSpan();
        $scope = Context::storage()->attach($parent->storeInContext(Context::getCurrent()));

        $result = (new Job())->run(static fn() => Span::getCurrent()->getContext()->getSpanId());
        self::assertSame($parent, Span::getCurrent());
        $scope->detach();
        $parent->end();

        $span = $this->spansByName()[Job::class . '::run'];
        self::assertSame($span->getSpanId(), $result);
        self::assertSame(SpanKind::KIND_INTERNAL, $span->getKind());
        self::assertSame($parent->getContext()->getSpanId(), $span->getParentSpanId());
        self::assertSame(StatusCode::STATUS_UNSET, $span->getStatus()->getCode());
        self::assertSame('keboola.opentelemetry_bundle.with_span', $span->getInstrumentationScope()->getName());
        $attributes = $span->getAttributes()->toArray();
        self::assertSame(Job::class . '::run', $attributes['code.function.name']);
        self::assertSame((new ReflectionClass(Job::class))->getFileName(), $attributes['code.file.path']);
        self::assertIsInt($attributes['code.line.number']);
        self::assertCount(3, $attributes);
    }

    public function testTakesNameKindAndAttributesFromTheAttribute(): void
    {
        $job = new Job();

        $job->positional();
        $job->named();

        $spans = $this->spansByName();
        self::assertSame(SpanKind::KIND_PRODUCER, $spans['import rows']->getKind());
        self::assertSame('file', $spans['import rows']->getAttributes()->get('my-app.source'));
        self::assertSame(SpanKind::KIND_CLIENT, $spans['send rows']->getKind());
        self::assertSame('queue', $spans['send rows']->getAttributes()->get('my-app.target'));
    }

    public function testRecordsOnlyTheMarkedArgumentsThatTheCallPasses(): void
    {
        (new Job())->parameters('123', 5, 'SECRET-CANARY', ['a', 'b'], new stdClass());

        $attributes = $this->spansByName()[Job::class . '::parameters']->getAttributes()->toArray();
        unset($attributes['code.function.name'], $attributes['code.file.path'], $attributes['code.line.number']);
        self::assertEquals(
            ['my-app.source' => 'file', 'my-app.job_id' => '123', 'rows' => 5, 'my-app.tags' => ['a', 'b']],
            $attributes,
        );
    }

    public function testRecordsAnExceptionFailsTheSpanAndRethrows(): void
    {
        $error = new RuntimeException('the job failed');

        try {
            (new Job())->fails($error);
            self::fail('The exception was swallowed');
        } catch (RuntimeException $caught) {
            self::assertSame($error, $caught);
        }

        // with the handlers of the SDK the span stays open on PHP 8.4 (record 0011)
        self::assertFalse(Span::getCurrent()->getContext()->isValid());
        $span = $this->spansByName()[Job::class . '::fails'];
        self::assertSame(StatusCode::STATUS_ERROR, $span->getStatus()->getCode());
        self::assertSame('the job failed', $span->getStatus()->getDescription());
        self::assertCount(1, $span->getEvents());
        self::assertSame('exception', $span->getEvents()[0]->getName());
    }

    public function testDetachesOnlyItsOwnScopeWhenTheMethodLeaksOne(): void
    {
        $before = Context::storage()->scope();

        (new Job())->leaks();

        self::assertSame([Job::class . '::leaks'], $this->spanNames());
        $leaked = Span::getCurrent();
        self::assertTrue($leaked->isRecording());
        Context::storage()->scope()?->detach();
        self::assertSame($before, Context::storage()->scope());
        $leaked->end();
    }

    public function testTracesAMethodThatReturnsByReference(): void
    {
        $job = new Job();

        $job->run(function () use ($job): void {
            $rows = &$job->rows();
            $rows[] = 'row';
            // the span of the method has ended, and the one of the caller is current again
            self::assertSame(['rows by reference'], $this->spanNames());
        });

        self::assertSame(['row'], $job->storedRows());
        self::assertFalse(Span::getCurrent()->getContext()->isValid());
        self::assertSame(['rows by reference', Job::class . '::run'], $this->spanNames());
        $spans = $this->spansByName();
        self::assertSame($spans[Job::class . '::run']->getSpanId(), $spans['rows by reference']->getParentSpanId());
    }

    public function testTracesAByReferenceMethodOfTraceMethodInsideAMarkedOne(): void
    {
        Spans::traceMethod(Dispatcher::class, 'nestedRows', static fn(): array => ['name' => 'nested rows']);
        $dispatcher = new Dispatcher();

        (new Job())->run(function () use ($dispatcher): void {
            $rows = &$dispatcher->nestedRows();
            $rows[] = 'row';
            self::assertSame(['nested rows'], $this->spanNames());
        });

        self::assertSame(['row'], $dispatcher->storedRows());
        self::assertFalse(Span::getCurrent()->getContext()->isValid());
        $spans = $this->spansByName();
        self::assertSame($spans[Job::class . '::run']->getSpanId(), $spans['nested rows']->getParentSpanId());
    }

    public function testEndsTheSpanOfAFiberThatIsDestroyedWhileSuspended(): void
    {
        // the context holds the tracer provider of the test
        $context = Context::getCurrent();
        $fiber = new Fiber(static function () use ($context): void {
            $scope = Context::storage()->attach($context);
            try {
                (new Job())->run(static fn() => Fiber::suspend());
            } finally {
                $scope->detach();
            }
        });
        $fiber->start();

        unset($fiber);

        self::assertSame([Job::class . '::run'], $this->spanNames());
        self::assertSame(
            StatusCode::STATUS_UNSET,
            $this->spansByName()[Job::class . '::run']->getStatus()->getCode(),
        );
    }

    public function testRecordsNoArgumentOfAVariadicMethod(): void
    {
        // the extension reads none, not even the marked fixed one
        (new Job())->variadic('first', 'rest');

        self::assertCount(3, $this->spansByName()['variadic']->getAttributes());
    }

    public function testRecordsTheFixedArgumentOfAVariadicMethodThatAnInterfaceDeclares(): void
    {
        (new Import())->append('first', 'SECRET-CANARY');

        $attributes = $this->spansByName()['append']->getAttributes();
        self::assertSame('first', $attributes->get('first'));
        self::assertStringNotContainsString('SECRET-CANARY', (string) json_encode($attributes->toArray()));
    }

    public function testTracesStaticMethodsAndFunctions(): void
    {
        self::assertSame(3, Job::aStatic());
        self::assertSame('x', tracedFunction('x'));

        $function = 'Keboola\\OpenTelemetryBundle\\Tests\\Support\\Traced\\tracedFunction';
        self::assertSame([Job::class . '::aStatic', $function], $this->spanNames());
        self::assertSame('x', $this->spansByName()[$function]->getAttributes()->get('my-app.value'));
    }

    public function testMakesASpanForEachRunOfAGenerator(): void
    {
        $numbers = [];
        foreach (tracedGenerator() as $number) {
            $numbers[] = $number;
            self::assertFalse(Span::getCurrent()->getContext()->isValid());
        }

        self::assertSame([1, 2], $numbers);
        self::assertSame(['numbers', 'numbers', 'numbers'], $this->spanNames());
    }

    public function testMakesNoSpanForAClosure(): void
    {
        // every closure of a namespace is named the same on PHP 8.2 and 8.3, so a hook of one would apply to others
        /** @var ArrayObject<int, string> $calls */
        $calls = new ArrayObject();
        $marked = #[WithSpan] static fn() => $calls->append('marked');
        $plain = static fn() => $calls->append('plain');

        $marked();
        $plain();

        self::assertSame(['marked', 'plain'], $calls->getArrayCopy());
        self::assertSame([], $this->spanNames());
        self::assertFalse(Span::getCurrent()->getContext()->isValid());
    }

    public function testTracesAMethodMarkedOnItsInterface(): void
    {
        (new Import())->import('someone', 'SECRET-CANARY');

        $span = $this->spansByName()['import'];
        self::assertSame('someone', $span->getAttributes()->get('user'));
        self::assertStringNotContainsString('SECRET-CANARY', (string) json_encode($span->getAttributes()->toArray()));
    }

    public function testRecordsTheArgumentThatTheInterfaceMarks(): void
    {
        (new Import())->move('prefix', 'bucket', 'SECRET-CANARY');

        $span = $this->spansByName()['move'];
        self::assertSame('bucket', $span->getAttributes()->get('my-app.target'));
        self::assertStringNotContainsString('SECRET-CANARY', (string) json_encode($span->getAttributes()->toArray()));
    }

    public function testTracesOnlyMarkedMethodsWhateverTheOrderOfTheCalls(): void
    {
        // the extension keeps the hook of the parent for every subclass that runs the method later
        (new BaseStep())->execute();
        (new OverridingStep())->execute();
        (new OverridingStep())->inherited();

        self::assertSame(
            [BaseStep::class . '::execute', BaseStep::class . '::execute', BaseStep::class . '::inherited'],
            $this->spanNames(),
        );
    }

    public function testDoesNothingOnAMethodThatAlreadyHasAHook(): void
    {
        $calls = 0;
        hook(Hooked::class, 'hookedElsewhere', pre: static function () use (&$calls): void {
            $calls++;
        });

        (new Hooked())->hookedElsewhere();

        self::assertSame(1, $calls);
        self::assertSame([], $this->spanNames());
    }

    public function testGivesWayToTraceMethodOnTheSameMethod(): void
    {
        Spans::traceMethod(Hooked::class, 'tracedTwice', static fn(): array => ['name' => 'from traceMethod']);

        (new Hooked())->tracedTwice();

        self::assertSame(['from traceMethod'], $this->spanNames());
    }
}
