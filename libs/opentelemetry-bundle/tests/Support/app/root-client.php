<?php

declare(strict_types=1);

// Client spans with and without a parent. Arguments: the autoloader. TEST_CASE names the case. Prints what the
// spans and the propagator did.
require $argv[1];

use GuzzleHttp\Client;
use GuzzleHttp\Exception\GuzzleException;
use Keboola\OpenTelemetryBundle\Tests\Support\Traced\Spans;
use OpenTelemetry\API\Globals;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\Context\Context;
use Symfony\Component\HttpClient\HttpClient;

$tracer = Globals::tracerProvider()->getTracer('test');
$result = [];

switch (getenv('TEST_CASE')) {
    case 'root-client':
        $span = Spans::start('root client', SpanKind::KIND_CLIENT);
        $scope = $span->activate();
        $result['recording'] = $span->isRecording();
        $result['valid'] = $span->getContext()->isValid();
        $result['carrier'] = Spans::carrier();
        $inner = Spans::start('internal in root client', SpanKind::KIND_INTERNAL);
        $result['internalRecording'] = $inner->isRecording();
        $result['internalValid'] = $inner->getContext()->isValid();
        $inner->end();
        $scope->detach();
        $span->end();
        break;

    case 'root-libraries':
        try {
            (new Client(['timeout' => 1]))->request('GET', (string) getenv('TEST_URL'));
        } catch (GuzzleException) {
        }
        try {
            HttpClient::create(['timeout' => 1])->request('GET', (string) getenv('TEST_URL'))->getStatusCode();
        } catch (Throwable) {
        }
        $database = new PDO('sqlite::memory:');
        $database->prepare('SELECT 1')->execute();
        break;

    case 'local-parent':
        $unit = Spans::start('unit', SpanKind::KIND_INTERNAL);
        $unitScope = $unit->activate();
        $span = Spans::start('client', SpanKind::KIND_CLIENT);
        $scope = $span->activate();
        $result['recording'] = $span->isRecording();
        $result['parent'] = $span->getContext()->getTraceId() === $unit->getContext()->getTraceId();
        $result['carrier'] = Spans::carrier();
        $result['carrierSpan'] = substr($span->getContext()->getSpanId(), 0, 16);
        $scope->detach();
        $span->end();
        $unitScope->detach();
        $unit->end();
        break;

    case 'remote-parent':
        $remote = Globals::propagator()->extract([
            'traceparent' => '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01',
        ]);
        $span = $tracer->spanBuilder('client')->setSpanKind(SpanKind::KIND_CLIENT)->setParent($remote)->startSpan();
        $scope = $span->activate();
        $result['recording'] = $span->isRecording();
        $result['carrier'] = Spans::carrier();
        $result['carrierSpan'] = $span->getContext()->getSpanId();
        $scope->detach();
        $span->end();
        break;

    case 'nested-client':
        $unit = Spans::start('unit', SpanKind::KIND_INTERNAL);
        $unitScope = $unit->activate();
        $outer = Spans::start('outer client', SpanKind::KIND_CLIENT);
        $outerScope = $outer->activate();
        $inner = Spans::start('inner client', SpanKind::KIND_CLIENT);
        $result['outerRecording'] = $outer->isRecording();
        $result['innerRecording'] = $inner->isRecording();
        $inner->end();
        $outerScope->detach();
        $outer->end();
        $unitScope->detach();
        $unit->end();
        break;

    case 'nested-same-kind':
        /** @var SpanKind::KIND_* $kind */
        $kind = (int) getenv('TEST_KIND');
        $unit = Spans::start('unit', SpanKind::KIND_INTERNAL);
        $unitScope = $unit->activate();
        $outer = Spans::start('outer', $kind);
        $outerScope = $outer->activate();
        $inner = Spans::start('inner', $kind);
        $result['outerRecording'] = $outer->isRecording();
        $result['innerRecording'] = $inner->isRecording();
        $inner->end();
        $outerScope->detach();
        $outer->end();
        $unitScope->detach();
        $unit->end();
        break;

    case 'producer-in-root-client':
        $span = Spans::start('root client', SpanKind::KIND_CLIENT);
        $scope = $span->activate();
        $producer = Spans::start('producer', SpanKind::KIND_PRODUCER);
        $result['producerRecording'] = $producer->isRecording();
        $result['producerValid'] = $producer->getContext()->isValid();
        $producer->end();
        $scope->detach();
        $span->end();
        break;
}

echo json_encode($result === [] ? new stdClass() : $result);
