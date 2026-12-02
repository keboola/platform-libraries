<?php

declare(strict_types=1);

// A request handler whose outgoing call fails. Argument: the autoloader; TEST_URL is what it calls.
require $argv[1];

use GuzzleHttp\Client;
use GuzzleHttp\Exception\GuzzleException;
use OpenTelemetry\API\Globals;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\API\Trace\StatusCode;

$root = Globals::tracerProvider()->getTracer('test')->spanBuilder('handle')
    ->setSpanKind(SpanKind::KIND_SERVER)
    ->startSpan();
$scope = $root->activate();

try {
    (new Client())->request('GET', (string) getenv('TEST_URL'));
} catch (GuzzleException $e) {
    $root->recordException(new RuntimeException('Call failed', 0, $e));
    $root->setStatus(StatusCode::STATUS_ERROR, $e->getMessage());
}

$scope->detach();
$root->end();
