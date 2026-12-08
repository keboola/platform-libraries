<?php

declare(strict_types=1);

// Puts the secret of PROBE_SECRET into the place that PROBE_PLACE names. Argument: the autoloader.
require dirname(__DIR__, 3) . '/vendor/autoload.php';

use OpenTelemetry\API\Globals;
use OpenTelemetry\API\Logs\LogRecord;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\Context\Context;

$secret = (string) getenv('PROBE_SECRET');
$place = (string) getenv('PROBE_PLACE');

if ($place === 'no span') {
    echo 'nothing traced';
    exit(0);
}

// the package does not export a client span that no other span surrounds
$unit = Globals::tracerProvider()->getTracer('probe')->spanBuilder('probe unit')->startSpan();
$span = Globals::tracerProvider()->getTracer('probe')->spanBuilder('probe span')
    ->setSpanKind(SpanKind::KIND_CLIENT)
    ->setParent($unit->storeInContext(Context::getRoot()))
    ->startSpan();
match ($place) {
    'attribute' => $span->setAttribute('my-app.value', $secret),
    // the package removes the path and the query of a client span
    'url' => $span->setAttribute('url.full', 'https://api.example.com/hooks/' . rawurlencode($secret)),
    'event' => $span->addEvent('step', ['my-app.value' => 'before ' . $secret . ' after']),
    'upper case' => $span->setAttribute('my-app.value', strtoupper($secret)),
    'url encoded' => $span->setAttribute('my-app.value', 'q=' . rawurlencode($secret)),
    'form encoded' => $span->setAttribute('my-app.value', 'q=' . urlencode($secret)),
    'json' => $span->setAttribute('my-app.value', json_encode(['value' => $secret], JSON_THROW_ON_ERROR)),
    default => null,
};
$span->end();
$unit->end();

if ($place === 'metric') {
    Globals::meterProvider()->getMeter('probe')->createCounter('calls')->add(1, ['my-app.value' => $secret]);
}
if ($place === 'log record') {
    Globals::loggerProvider()->getLogger('probe')->emit(new LogRecord($secret));
}
if ($place === 'stderr') {
    file_put_contents('php://stderr', 'failed with ' . $secret . "\n");
}
echo $place === 'stdout' ? 'printed ' . $secret : 'done';
exit($place === 'failure' ? 3 : 0);
