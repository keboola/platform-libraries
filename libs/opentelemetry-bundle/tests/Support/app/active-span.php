<?php

declare(strict_types=1);

// The package is set up while a span is active, as when the SDK starts a span while Composer loads it.
require $argv[1];

use Keboola\OpenTelemetryBundle\Sdk\Bootstrap;
use OpenTelemetry\API\Trace\Span;
use OpenTelemetry\API\Trace\SpanContext;

$scope = Span::wrap(SpanContext::create('0af7651916cd43dd8448eb211c80319c', 'b7ad6b7169203331'))->activate();
Bootstrap::register();
$scope->detach();
