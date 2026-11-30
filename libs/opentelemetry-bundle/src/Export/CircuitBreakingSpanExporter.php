<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Export;

use Closure;
use OpenTelemetry\SDK\Common\Future\CancellationInterface;
use OpenTelemetry\SDK\Common\Future\CompletedFuture;
use OpenTelemetry\SDK\Common\Future\FutureInterface;
use OpenTelemetry\SDK\Trace\SpanExporterInterface;
use Throwable;

/**
 * Drops spans without calling the wrapped exporter for a while after an export failed (record 0012).
 */
class CircuitBreakingSpanExporter implements SpanExporterInterface
{
    public const SHARED_STATE_KEY = 'keboola.opentelemetry.span_export_paused_until';

    private const COOL_DOWN_NANOS = 30 * 1_000_000_000;

    /** @var Closure(): int monotonic time in nanoseconds */
    private readonly Closure $nanoTime;

    private ?int $pausedUntil = null;

    /** True while this instance makes the one export that ends a pause shared through APCu. */
    private bool $probing = false;

    /**
     * @param (Closure(): int)|null $nanoTime monotonic time in nanoseconds
     */
    public function __construct(
        private readonly SpanExporterInterface $exporter,
        ?Closure $nanoTime = null,
    ) {
        $this->nanoTime = $nanoTime ?? static fn(): int => (int) hrtime(true);
    }

    /**
     * @return FutureInterface<bool>
     */
    public function export(iterable $batch, ?CancellationInterface $cancellation = null): FutureInterface
    {
        if ($this->isPaused()) {
            return new CompletedFuture(false);
        }

        try {
            return $this->exporter->export($batch, $cancellation)
                ->map(function (bool $exported): bool {
                    if ($exported) {
                        $this->resume();
                    } else {
                        $this->pause();
                    }

                    return $exported;
                })
                ->catch(function (Throwable $e): bool {
                    $this->pause();

                    return false;
                });
        } catch (Throwable) {
            $this->pause();

            return new CompletedFuture(false);
        }
    }

    public function shutdown(?CancellationInterface $cancellation = null): bool
    {
        return $this->exporter->shutdown($cancellation);
    }

    public function forceFlush(?CancellationInterface $cancellation = null): bool
    {
        return $this->exporter->forceFlush($cancellation);
    }

    private function isPaused(): bool
    {
        $now = ($this->nanoTime)();
        if ($this->pausedUntil !== null) {
            if ($now < $this->pausedUntil) {
                return true;
            }
            $this->pausedUntil = null;
        }

        if (!$this->isSharedStateAvailable()) {
            return false;
        }
        $sharedPausedUntil = apcu_fetch(self::SHARED_STATE_KEY);
        if (!is_int($sharedPausedUntil)) {
            return false;
        }
        if ($now < $sharedPausedUntil) {
            return true;
        }

        // Whoever moves the expired pause on first probes. The others stay paused until the probe ends,
        // so they do not all wait for the timeout.
        $this->probing = apcu_cas(self::SHARED_STATE_KEY, $sharedPausedUntil, $now + self::COOL_DOWN_NANOS);

        return !$this->probing;
    }

    private function pause(): void
    {
        $this->probing = false;
        $this->pausedUntil = ($this->nanoTime)() + self::COOL_DOWN_NANOS;

        if ($this->isSharedStateAvailable()) {
            // No TTL: an expired entry is what tells the next exporter that a probe is due.
            apcu_store(self::SHARED_STATE_KEY, $this->pausedUntil);
        }
    }

    private function resume(): void
    {
        if (!$this->probing) {
            return;
        }
        $this->probing = false;

        apcu_delete(self::SHARED_STATE_KEY);
    }

    private function isSharedStateAvailable(): bool
    {
        return function_exists('apcu_enabled') && apcu_enabled();
    }
}
