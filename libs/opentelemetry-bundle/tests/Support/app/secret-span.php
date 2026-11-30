<?php

declare(strict_types=1);

require $argv[1];

use OpenTelemetry\API\Globals;
use OpenTelemetry\API\Trace\SpanKind;

Globals::tracerProvider()->getTracer('test')->spanBuilder('work')
    ->setSpanKind(SpanKind::KIND_CLIENT)
    ->setAttribute('url.full', 'https://user:SECRET-CANARY-userinfo@host.test/SECRET-CANARY-path')
    ->startSpan()
    ->end();
