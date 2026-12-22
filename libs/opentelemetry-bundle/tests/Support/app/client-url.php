<?php

declare(strict_types=1);

// A request handler that calls TEST_URL with Guzzle and with the Symfony HttpClient.
require dirname(__DIR__, 3) . '/vendor/autoload.php';

use GuzzleHttp\Client;
use OpenTelemetry\API\Globals;
use OpenTelemetry\API\Trace\SpanKind;
use Symfony\Component\HttpClient\HttpClient;

$root = Globals::tracerProvider()->getTracer('test')->spanBuilder('handle')
    ->setSpanKind(SpanKind::KIND_SERVER)
    ->startSpan();
$scope = $root->activate();

(new Client())->request('GET', (string) getenv('TEST_URL'));
HttpClient::create()->request('POST', (string) getenv('TEST_URL'))->getStatusCode();

$scope->detach();
$root->end();
