<?php

declare(strict_types=1);

// Ends a process while spans are open. Arguments: the autoloader; the way to end comes from TEST_END.
require $argv[1];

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
}
