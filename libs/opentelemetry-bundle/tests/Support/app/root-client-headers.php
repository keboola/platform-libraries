<?php

declare(strict_types=1);

// Calls of the libraries to TEST_URL: without a span around them, then inside an INTERNAL span, and a Messenger
// encode inside a root client span. Prints the result as one JSON line to the error output, because the console
// exporter writes to the standard output. Arguments: the autoloader.
require $argv[1];

use GuzzleHttp\Client;
use Keboola\OpenTelemetryBundle\Messenger\TraceContextSerializer;
use Keboola\OpenTelemetryBundle\Tests\Support\Traced\Spans;
use OpenTelemetry\API\Trace\SpanKind;
use Symfony\Component\HttpClient\HttpClient;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\Transport\Serialization\PhpSerializer;

$url = (string) getenv('TEST_URL');
(new Client())->request('GET', $url . '/guzzle-sync');
(new Client())->requestAsync('GET', $url . '/guzzle-async')->wait();
HttpClient::create()->request('GET', $url . '/symfony')->getStatusCode();
(new PDO('sqlite::memory:'))->prepare('SELECT 1')->execute();

$span = Spans::start('root client', SpanKind::KIND_CLIENT);
$scope = $span->activate();
$encoded = (new TraceContextSerializer(new PhpSerializer()))->encode(new Envelope(new stdClass()));
$scope->detach();
$span->end();

$job = Spans::start('job', SpanKind::KIND_INTERNAL);
$scope = $job->activate();
(new Client())->request('GET', $url . '/guzzle-in-job');
HttpClient::create()->request('GET', $url . '/symfony-in-job')->getStatusCode();
$scope->detach();
$job->end();

fwrite(STDERR, 'RESULT:' . json_encode(['messengerHeaders' => $encoded['headers'] ?? []]) . "\n");
