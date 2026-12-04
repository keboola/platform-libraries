<?php

declare(strict_types=1);

// A worker's dispatch of a received message, in a project that has the package installed as a dependency. The
// argument is the path of the autoloader.
require $argv[1];

use OpenTelemetry\API\Globals;
use OpenTelemetry\SDK\Trace\TracerProviderInterface;
use Symfony\Component\Messenger\Envelope;
use Symfony\Component\Messenger\MessageBus;
use Symfony\Component\Messenger\Stamp\ReceivedStamp;

(new MessageBus())->dispatch(new Envelope(new stdClass(), [new ReceivedStamp('async')]));

$tracerProvider = Globals::tracerProvider();
assert($tracerProvider instanceof TracerProviderInterface);
$tracerProvider->forceFlush();
