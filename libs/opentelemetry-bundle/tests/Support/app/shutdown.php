<?php

declare(strict_types=1);

// Ends a process while spans are open. Arguments: the autoloader; the way to end comes from TEST_END, what a
// shutdown function of the application does from TEST_SHUTDOWN.
require $argv[1];

use Keboola\OpenTelemetryBundle\Sdk\ShutdownSpanCloser;
use OpenTelemetry\API\Globals;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\API\Trace\StatusCode;
use OpenTelemetry\Context\Context;

$tracer = Globals::tracerProvider()->getTracer('test');

$tracer->spanBuilder('finished')->startSpan()->end();
$root = $tracer->spanBuilder('root')->setSpanKind(SpanKind::KIND_SERVER)->startSpan();
$root->activate();
$child = $tracer->spanBuilder('child')->startSpan();
$child->activate();
// the same span in a second scope, and a scope whose span has already ended
Context::getCurrent()->activate();
$ended = $tracer->spanBuilder('ended in scope')->startSpan();
$ended->activate();
$ended->setStatus(StatusCode::STATUS_OK)->end();

if (getenv('TEST_SHUTDOWN') !== false) {
    register_shutdown_function(static function () use ($tracer, $child): void {
        $cleanup = $tracer->spanBuilder('cleanup')->startSpan();
        $cleanup->setAttribute('shutting_down', ShutdownSpanCloser::isShuttingDown())->end();
        if (getenv('TEST_SHUTDOWN') === 'warns') {
            trigger_error('not fatal', E_USER_WARNING);
        }
        if (getenv('TEST_SHUTDOWN') === 'ends the child') {
            $child->setStatus(StatusCode::STATUS_ERROR, 'cleanup failed')->end();
        }
    });
}

switch (getenv('TEST_END')) {
    case 'exception':
        throw new RuntimeException('SECRET-CANARY in the message');
    case 'memory':
        ini_set('memory_limit', '32M');
        $text = str_repeat('x', 64 * 1024 * 1024);
        break;
    case 'warning':
        trigger_error('not fatal', E_USER_WARNING);
        exit(0);
    case 'exit':
        exit(0);
    case 'failed':
        $root->setAttribute('shutting_down', ShutdownSpanCloser::isShuttingDown());
        ShutdownSpanCloser::failOpenSpans('terminated by signal 15');
        exit(143);
    case 'failed, then fatal':
        ShutdownSpanCloser::failOpenSpans('terminated by signal 15');
        throw new RuntimeException('SECRET-CANARY in the message');
}
