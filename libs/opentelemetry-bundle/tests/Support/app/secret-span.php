<?php

declare(strict_types=1);

require $argv[1];

use OpenTelemetry\API\Globals;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\Context\Context;

$unit = Globals::tracerProvider()->getTracer('test')->spanBuilder('unit')->startSpan();
Globals::tracerProvider()->getTracer('test')->spanBuilder('work')
    ->setSpanKind(SpanKind::KIND_CLIENT)
    ->setParent($unit->storeInContext(Context::getRoot()))
    ->setAttribute('url.full', 'https://user:SECRET-CANARY-userinfo@host.test/jobs?token=SECRET-CANARY-query')
    ->startSpan()
    ->end();
$unit->end();
