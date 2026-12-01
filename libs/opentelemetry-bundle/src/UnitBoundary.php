<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle;

use OpenTelemetry\API\Behavior\LogsMessagesTrait;
use OpenTelemetry\API\Globals;
use OpenTelemetry\Context\Context;
use OpenTelemetry\Context\ContextStorageScopeInterface;
use OpenTelemetry\SDK\Trace\TracerProviderInterface;
use Throwable;

/**
 * One unit of work of a long running process, such as a request, a message or a job (record 0018).
 */
final class UnitBoundary
{
    use LogsMessagesTrait;

    private bool $ended = false;

    private function __construct(private readonly ?ContextStorageScopeInterface $baseline)
    {
    }

    public static function begin(): self
    {
        return new self(Context::storage()->scope());
    }

    /**
     * Detaches the scopes attached since begin() and exports the finished spans. Ends no span. Never throws.
     */
    public function end(): void
    {
        if ($this->ended) {
            return;
        }
        $this->ended = true;

        try {
            while (($scope = Context::storage()->scope()) !== null && $scope !== $this->baseline) {
                $scope->detach();
            }
            if ($scope === null && $this->baseline !== null) {
                self::logWarning(
                    'The scope on which a unit of work began is gone, so all scopes are detached.'
                    . ' End nested units in the reverse order of their start.',
                );
            }
        } catch (Throwable) {
            // tracing is best effort
        }

        try {
            $tracerProvider = Globals::tracerProvider();
            if ($tracerProvider instanceof TracerProviderInterface) {
                $tracerProvider->forceFlush();
            }
        } catch (Throwable) {
            // tracing is best effort
        }
    }
}
