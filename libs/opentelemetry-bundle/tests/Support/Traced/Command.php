<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Traced;

use LogicException;
use OpenTelemetry\API\Globals;
use OpenTelemetry\API\Instrumentation\SpanAttribute;
use OpenTelemetry\API\Instrumentation\WithSpan;
use OpenTelemetry\Context\Context;
use RuntimeException;

/**
 * The work of the scripts of tests/Support/app, once marked with #[WithSpan] and once for Spans::traceMethod().
 */
class Command
{
    #[WithSpan('attribute work')]
    public function marked(string $outcome): void
    {
        $this->end($outcome);
    }

    public function traced(string $outcome): void
    {
        $this->end($outcome);
    }

    /**
     * @param list<string> $list
     */
    #[WithSpan(attributes: ['my-app.callback' => 'https://user:SECRET-CANARY-a@host.test/SECRET-CANARY-b'])]
    public function secrets(
        #[SpanAttribute('my-app.url')]
        string $url,
        #[SpanAttribute('my-app.token')]
        string $token,
        #[SpanAttribute('my-app.list')]
        array $list,
    ): void {
    }

    private function end(string $outcome): void
    {
        switch ($outcome) {
            case 'sigterm':
                posix_kill((int) getmypid(), SIGTERM);
                // the handler runs between two statements, and ends the process
                usleep(1000);
                throw new LogicException('The signal did not end the process');
            case 'signal that the command survives':
                try {
                    posix_kill((int) getmypid(), SIGTERM);
                    usleep(1000);
                } catch (RuntimeException) {
                    // thrown by a handleSignal() that interrupts the work this way
                }
                break;
            case 'fatal':
                ini_set('memory_limit', '32M');
                echo str_repeat('x', 64 * 1024 * 1024);
                break;
            case 'compile error':
                // unlike running out of memory, this runs the post hooks of the open calls
                eval('class Closure {}');
                break;
            case 'exit':
                exit(0);
            case 'throw':
                throw new RuntimeException('the work failed');
            case 'leak and throw':
                $span = Globals::tracerProvider()->getTracer('test')->spanBuilder('leaked')->startSpan();
                Context::storage()->attach($span->storeInContext(Context::getCurrent()));
                throw new RuntimeException('the work failed');
        }
    }
}
