<?php

declare(strict_types=1);

// Spans under one or more requests, for the span limit (record 0049). Arguments: the autoloader. TEST_CASE names the
// case, TEST_CHILDREN the number of child spans of each request. Prints what the spans and the propagator did.
require $argv[1];

use Keboola\OpenTelemetryBundle\Tests\Support\Traced\Spans;
use OpenTelemetry\API\Globals;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\Context\Context;
use OpenTelemetry\Context\ContextKeys;

$children = (int) getenv('TEST_CHILDREN');
$result = [];

$request = static function (string $name) use ($children): void {
    assert($name !== '');
    $root = Spans::start($name, SpanKind::KIND_SERVER);
    $scope = $root->activate();
    for ($i = 1; $i <= $children; $i++) {
        Spans::start($name . ' child ' . $i, SpanKind::KIND_INTERNAL)->end();
    }
    $scope->detach();
    $root->end();
};

switch (getenv('TEST_CASE')) {
    case 'children':
        $request('request');
        break;

    case 'two-requests':
        $request('first');
        $request('second');
        break;

    case 'after-root-end':
        $root = Spans::start('request', SpanKind::KIND_SERVER);
        $scope = $root->activate();
        $root->end();
        for ($i = 1; $i <= $children; $i++) {
            Spans::start('request child ' . $i, SpanKind::KIND_INTERNAL)->end();
        }
        $scope->detach();
        break;

    case 'remote-parent':
        $remote = Globals::propagator()->extract([
            'traceparent' => '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01',
        ]);
        $root = Globals::tracerProvider()->getTracer('test')->spanBuilder('request')
            ->setSpanKind(SpanKind::KIND_SERVER)->setParent($remote)->startSpan();
        $scope = $root->activate();
        for ($i = 1; $i <= $children; $i++) {
            Spans::start('request child ' . $i, SpanKind::KIND_INTERNAL)->end();
        }
        $scope->detach();
        $root->end();
        break;

    case 'context-without-root':
        $root = Spans::start('request', SpanKind::KIND_SERVER);
        $scope = Context::getCurrent()->with(ContextKeys::span(), $root)->activate();
        for ($i = 1; $i <= $children; $i++) {
            Spans::start('request child ' . $i, SpanKind::KIND_INTERNAL)->end();
        }
        $scope->detach();
        $root->end();
        break;

    case 'nested':
        $root = Spans::start('request', SpanKind::KIND_SERVER);
        $rootScope = $root->activate();
        $kept = Spans::start('kept', SpanKind::KIND_INTERNAL);
        $keptScope = $kept->activate();
        $over = Spans::start('over', SpanKind::KIND_CLIENT);
        $overScope = $over->activate();
        $under = Spans::start('under over', SpanKind::KIND_INTERNAL);
        $result['overRecording'] = $over->isRecording();
        $result['underRecording'] = $under->isRecording();
        $result['underSpan'] = $under->getContext()->getSpanId();
        $result['carrier'] = Spans::carrier();
        $result['traceId'] = $kept->getContext()->getTraceId();
        $result['keptSpan'] = $kept->getContext()->getSpanId();
        $under->end();
        $overScope->detach();
        $over->end();
        $keptScope->detach();
        $kept->end();
        $rootScope->detach();
        $root->end();
        break;
}

echo json_encode($result === [] ? new stdClass() : $result);
