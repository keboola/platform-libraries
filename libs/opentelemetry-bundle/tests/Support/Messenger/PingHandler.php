<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Messenger;

use OpenTelemetry\API\Globals;
use OpenTelemetry\Context\Context;
use RuntimeException;

/**
 * What a message does is in its text.
 */
class PingHandler
{
    /** @var array<string, true> */
    private array $failed = [];

    public function __construct(private readonly Probe $probe)
    {
    }

    public function __invoke(Ping $message): void
    {
        $this->probe->record($message->text);
        $tracer = Globals::tracerProvider()->getTracer('test');
        $tracer->spanBuilder('work ' . $message->text)->startSpan()->end();

        if (str_contains($message->text, 'leak')) {
            // as the instrumentations of contrib attach, without the checks of Context::activate()
            $span = $tracer->spanBuilder('leaked ' . $message->text)->startSpan();
            Context::storage()->attach($span->storeInContext(Context::getCurrent()));
        }
        if (str_contains($message->text, 'fail-always')
            || (str_contains($message->text, 'fail-once') && !isset($this->failed[$message->text]))
        ) {
            $this->failed[$message->text] = true;

            throw new RuntimeException('Failed on purpose');
        }
    }
}
