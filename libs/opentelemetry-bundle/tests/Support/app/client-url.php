<?php

declare(strict_types=1);

// A request handler that calls TEST_URL with Guzzle and with the Symfony HttpClient, and BAD_URL with the latter.
require dirname(__DIR__, 3) . '/vendor/autoload.php';

use GuzzleHttp\Client;
use OpenTelemetry\API\Globals;
use OpenTelemetry\API\Trace\SpanKind;
use Symfony\Component\HttpClient\Exception\InvalidArgumentException;
use Symfony\Component\HttpClient\HttpClient;

$root = Globals::tracerProvider()->getTracer('test')->spanBuilder('handle')
    ->setSpanKind(SpanKind::KIND_SERVER)
    ->startSpan();
$scope = $root->activate();

(new Client())->request('GET', (string) getenv('TEST_URL'));
$client = HttpClient::create();
$client->request('POST', (string) getenv('TEST_URL'))->getStatusCode();
try {
    $client->request('PUT', (string) getenv('BAD_URL'));
    exit(1);
} catch (InvalidArgumentException) {
}

$scope->detach();
$root->end();
