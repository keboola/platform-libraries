<?php

declare(strict_types=1);

// Traces a little work with the SDK as a service gets it. Arguments: the autoloader and the collector's
// directory.
require $argv[1];

use OpenTelemetry\API\Common\Time\Clock;
use OpenTelemetry\API\Common\Time\ClockInterface;
use OpenTelemetry\API\Globals;
use OpenTelemetry\API\Logs\LogRecord;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\Context\Context;

// What a framework does when it reads its .env file: after Composer, before the first span.
if (getenv('TEST_RUNTIME_PROPAGATORS') !== false) {
    $_SERVER['OTEL_PROPAGATORS'] = getenv('TEST_RUNTIME_PROPAGATORS');
}

$clock = new class implements ClockInterface {
    public int $now = 1_800_000_000 * ClockInterface::NANOS_PER_SECOND;

    public function now(): int
    {
        return $this->now;
    }
};
Clock::setDefault($clock);

$requests = static fn(): int => count(glob(getenv('COLLECTOR_DIRECTORY') . '/*') ?: []);
$tracer = Globals::tracerProvider()->getTracer('test');
$result = ['propagators' => Globals::propagator()->fields()];

// a request whose caller did not sample the trace
$caller = Globals::propagator()->extract(['traceparent' => '00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-00']);
$span = $tracer->spanBuilder('unsampled caller')->setSpanKind(SpanKind::KIND_SERVER)->setParent($caller)->startSpan();
$result['recordsUnsampledCaller'] = $span->isRecording();
$span->end();

// a client span that no span surrounds
$rootClient = $tracer->spanBuilder('root client')->setSpanKind(SpanKind::KIND_CLIENT)->startSpan();
$result['recordsRootClient'] = $rootClient->isRecording();
$rootClient->end();

// a client span inside a client span inside a job, as from two instrumentations of one call
$job = $tracer->spanBuilder('job')->startSpan();
$jobScope = $job->storeInContext(Context::getCurrent())->activate();
$outer = $tracer->spanBuilder('outer client')->setSpanKind(SpanKind::KIND_CLIENT)->startSpan();
$scope = $outer->storeInContext(Context::getCurrent())->activate();
$inner = $tracer->spanBuilder('inner client')->setSpanKind(SpanKind::KIND_CLIENT)->startSpan();
$result['recordsNestedClient'] = $inner->isRecording();
$inner->end();
$scope->detach();
$outer->end();
$jobScope->detach();
$job->end();

// more spans than the default batch of the SDK, over more time than its default delay
for ($i = 0; $i < 600; $i++) {
    $tracer->spanBuilder('work')->startSpan()->end();
    $clock->now += ClockInterface::NANOS_PER_SECOND / 10;
}
$result['requestsDuringWork'] = $requests();

// the package does not export a client span that no other span surrounds
$unit = $tracer->spanBuilder('unit')->startSpan();
$unitScope = $unit->storeInContext(Context::getCurrent())->activate();
$database = new PDO('sqlite::memory:');
$statement = $database->prepare("SELECT 'SECRET-CANARY' AS value WHERE 1 = ?");
$statement->execute([1]);
$statement->fetchAll();
$unitScope->detach();
$unit->end();

Globals::meterProvider()->getMeter('test')->createCounter('calls')->add(1);
Globals::loggerProvider()->getLogger('test')->emit(new LogRecord('message'));

echo json_encode($result);
