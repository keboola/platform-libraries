<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit;

use ArrayObject;
use Keboola\OpenTelemetryBundle\Tests\Support\ArrayLogWriter;
use Keboola\OpenTelemetryBundle\UnitBoundary;
use OpenTelemetry\API\Behavior\Internal\Logging;
use OpenTelemetry\API\Common\Time\Clock;
use OpenTelemetry\API\Globals;
use OpenTelemetry\API\Instrumentation\Configurator;
use OpenTelemetry\API\Trace\NoopTracerProvider;
use OpenTelemetry\API\Trace\Propagation\TraceContextPropagator;
use OpenTelemetry\API\Trace\Span;
use OpenTelemetry\API\Trace\SpanInterface;
use OpenTelemetry\API\Trace\TracerProviderInterface as ApiTracerProviderInterface;
use OpenTelemetry\Context\Context;
use OpenTelemetry\Context\ContextInterface;
use OpenTelemetry\Context\ContextStorageScopeInterface;
use OpenTelemetry\Context\ScopeInterface;
use OpenTelemetry\SDK\Trace\ImmutableSpan;
use OpenTelemetry\SDK\Trace\Sampler\AlwaysOnSampler;
use OpenTelemetry\SDK\Trace\Sampler\ParentBased;
use OpenTelemetry\SDK\Trace\SpanExporter\InMemoryExporter;
use OpenTelemetry\SDK\Trace\SpanProcessor\BatchSpanProcessor;
use OpenTelemetry\SDK\Trace\SpanProcessorInterface;
use OpenTelemetry\SDK\Trace\TracerProvider;
use OpenTelemetry\SDK\Trace\TracerProviderInterface;
use PHPUnit\Framework\TestCase;
use RuntimeException;

class UnitBoundaryTest extends TestCase
{
    /** @var ArrayObject<int, ImmutableSpan> */
    private ArrayObject $exported;
    private ?ScopeInterface $configuration = null;
    private ?ContextStorageScopeInterface $configurationScope = null;

    protected function setUp(): void
    {
        parent::setUp();
        $this->exported = new ArrayObject();
    }

    protected function tearDown(): void
    {
        if ($this->configuration !== null) {
            // what a test left above the configuration goes first
            while (($scope = Context::storage()->scope()) !== null && $scope !== $this->configurationScope) {
                $scope->detach();
            }
            $this->configuration->detach();
            $this->configuration = null;
        }
        while (($scope = Context::storage()->scope()) !== null) {
            $scope->detach();
        }
        Logging::reset();
        parent::tearDown();
    }

    public function testDetachesEveryScopeAttachedDuringTheUnit(): void
    {
        $this->useTracerProvider($this->batchingProvider());
        $baseline = Context::storage()->scope();
        $unit = UnitBoundary::begin();
        $this->attach($this->startSpan('first'));
        $this->attach($this->startSpan('second'));

        $unit->end();

        self::assertSame($baseline, Context::storage()->scope());
    }

    public function testKeepsTheScopesOfTheCaller(): void
    {
        $this->useTracerProvider($this->batchingProvider());
        $caller = $this->startSpan('caller');
        $this->attach($caller);
        $unit = UnitBoundary::begin();
        $this->attach($this->startSpan('inside'));

        $unit->end();

        self::assertSame($caller, Span::getCurrent());
    }

    public function testKeepsACallerScopeOfTheContextThatTheUnitActivatedAgain(): void
    {
        $this->useTracerProvider($this->batchingProvider());
        $this->attach($this->startSpan('caller'));
        $baseline = Context::storage()->scope();
        $unit = UnitBoundary::begin();
        Context::storage()->attach(Context::getCurrent());

        $unit->end();

        self::assertSame($baseline, Context::storage()->scope());
    }

    public function testWarnsWhenTheScopeItBeganOnIsGone(): void
    {
        $log = new ArrayLogWriter();
        Logging::setLogWriter($log);
        Context::storage()->attach(Context::getCurrent());
        $outer = UnitBoundary::begin();
        Context::storage()->attach(Context::getCurrent());
        $inner = UnitBoundary::begin();
        $outer->end();

        // out of order: the outer unit has detached the scope that the inner one began on
        $inner->end();

        self::assertCount(1, $log->records);
        self::assertSame('warning', $log->records[0]['level']);
        self::assertStringContainsString('reverse order', (string) json_encode($log->records[0]['message']));
    }

    public function testSaysNothingWhenUnitsEndInOrder(): void
    {
        $log = new ArrayLogWriter();
        Logging::setLogWriter($log);
        $outer = UnitBoundary::begin();
        Context::storage()->attach(Context::getCurrent());
        $inner = UnitBoundary::begin();
        Context::storage()->attach(Context::getCurrent());
        $inner->end();
        $outer->end();

        self::assertSame([], $log->records);
    }

    public function testDetachesEverythingWhenTheUnitBeganWithoutAScope(): void
    {
        $unit = UnitBoundary::begin();
        Context::storage()->attach(Context::getRoot());
        Context::storage()->attach(Context::getRoot());

        $unit->end();

        self::assertNull(Context::storage()->scope());
    }

    public function testExportsTheSpansOfTheUnit(): void
    {
        $this->useTracerProvider($this->batchingProvider());
        $unit = UnitBoundary::begin();
        $this->startSpan('work')->end();
        self::assertSame([], $this->exportedNames());

        $unit->end();

        self::assertSame(['work'], $this->exportedNames());
    }

    public function testDoesNotEndASpanThatTheUnitLeftOpen(): void
    {
        $this->useTracerProvider($this->batchingProvider());
        $unit = UnitBoundary::begin();
        $open = $this->startSpan('open');
        $this->attach($open);

        $unit->end();

        self::assertTrue($open->isRecording());
        self::assertSame([], $this->exportedNames());
    }

    public function testExportsASpanOnceWhenItsOwnerEndsItAgain(): void
    {
        $this->useTracerProvider($this->batchingProvider());
        $unit = UnitBoundary::begin();
        $span = $this->startSpan('work');
        $this->attach($span);
        $span->end();
        $unit->end();

        $span->end();
        UnitBoundary::begin()->end();

        self::assertSame(['work'], $this->exportedNames());
    }

    public function testASecondEndDoesNothing(): void
    {
        $this->useTracerProvider($this->batchingProvider());
        $unit = UnitBoundary::begin();
        $unit->end();
        $later = $this->startSpan('later');
        $this->attach($later);
        $this->startSpan('buffered')->end();

        $unit->end();

        self::assertSame($later, Span::getCurrent());
        self::assertSame([], $this->exportedNames());
    }

    public function testAnInnerUnitLeavesTheOuterUnitInPlace(): void
    {
        $this->useTracerProvider($this->batchingProvider());
        $outer = UnitBoundary::begin();
        $outerSpan = $this->startSpan('outer');
        $this->attach($outerSpan);
        $inner = UnitBoundary::begin();
        $this->attach($this->startSpan('inner'));

        $inner->end();
        self::assertSame($outerSpan, Span::getCurrent());

        $outer->end();
        self::assertFalse(Span::getCurrent()->getContext()->isValid());
    }

    public function testDoesNotLeaveAScopeBehindWithoutAnSdk(): void
    {
        $this->useTracerProvider(new NoopTracerProvider());
        $baseline = Context::storage()->scope();

        for ($i = 0; $i < 1000; $i++) {
            $unit = UnitBoundary::begin();
            $this->attach($this->startSpan('request'));
            $unit->end();
        }

        self::assertSame($baseline, Context::storage()->scope());
    }

    public function testAnUnsampledUnitDoesNotBecomeTheParentOfTheNextOne(): void
    {
        $this->useTracerProvider($this->batchingProvider(new ParentBased(new AlwaysOnSampler())));
        $unit = UnitBoundary::begin();
        $caller = TraceContextPropagator::getInstance()->extract(
            ['traceparent' => '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-00'],
        );
        $unsampled = $this->startSpan('unsampled', $caller);
        self::assertFalse($unsampled->isRecording());
        // left in scope, as contrib's Symfony instrumentation does with a span that does not record
        $this->attach($unsampled);
        $unit->end();

        $unit = UnitBoundary::begin();
        $this->startSpan('next')->end();
        $unit->end();

        self::assertSame(['next'], $this->exportedNames());
        $next = $this->exported[0] ?? null;
        self::assertNotNull($next);
        self::assertFalse($next->getParentContext()->isValid());
        self::assertNotSame('0af7651916cd43dd8448eb211c80319c', $next->getTraceId());
    }

    public function testDoesNotThrowWhenTheExportFails(): void
    {
        $processor = $this->createMock(SpanProcessorInterface::class);
        $processor->expects(self::once())->method('forceFlush')->willThrowException(new RuntimeException('broken'));
        $this->useTracerProvider(new TracerProvider($processor));
        $baseline = Context::storage()->scope();
        $unit = UnitBoundary::begin();
        Context::storage()->attach(Context::getCurrent());

        $unit->end();

        self::assertSame($baseline, Context::storage()->scope());
    }

    private function batchingProvider(?ParentBased $sampler = null): TracerProviderInterface
    {
        return new TracerProvider(
            new BatchSpanProcessor(new InMemoryExporter($this->exported), Clock::getDefault()),
            sampler: $sampler ?? new AlwaysOnSampler(),
        );
    }

    private function useTracerProvider(ApiTracerProviderInterface $tracerProvider): void
    {
        $this->configuration = Configurator::create()->withTracerProvider($tracerProvider)->activate();
        $this->configurationScope = Context::storage()->scope();
    }

    /**
     * @param non-empty-string $name
     */
    private function startSpan(string $name, ?ContextInterface $parent = null): SpanInterface
    {
        $builder = Globals::tracerProvider()->getTracer('test')->spanBuilder($name);
        if ($parent !== null) {
            $builder->setParent($parent);
        }

        return $builder->startSpan();
    }

    /**
     * As an instrumentation does it: without the scope object that reports a missing detach.
     */
    private function attach(SpanInterface $span): void
    {
        Context::storage()->attach($span->storeInContext(Context::getCurrent()));
    }

    /**
     * @return list<string>
     */
    private function exportedNames(): array
    {
        return array_values(array_map(
            static fn(ImmutableSpan $span): string => $span->getName(),
            $this->exported->getArrayCopy(),
        ));
    }
}
