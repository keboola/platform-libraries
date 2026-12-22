<?php

declare(strict_types=1);

// A service that sets the settings of the package after Composer has loaded it, as Symfony Dotenv or putenv() do,
// and then exports one span that holds PROBE_SECRET in the query of a URL. Argument: the autoloader.
// DOTENV_LINES: lines for a .env file that Symfony Dotenv loads. LATE_PUTENV: `NAME=value`.
require $argv[1];

use OpenTelemetry\API\Globals;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\Context\Context;
use OpenTelemetry\SDK\Trace\TracerProviderInterface;
use Symfony\Component\Dotenv\Dotenv;

$lines = (string) getenv('DOTENV_LINES');
if ($lines !== '') {
    $file = sys_get_temp_dir() . '/late-settings-' . bin2hex(random_bytes(6)) . '.env';
    file_put_contents($file, str_replace('\n', "\n", $lines) . "\n");
    (new Dotenv())->load($file);
    unlink($file);
}
$putenv = (string) getenv('LATE_PUTENV');
if ($putenv !== '') {
    putenv($putenv);
}

$unit = Globals::tracerProvider()->getTracer('probe')->spanBuilder('probe unit')->startSpan();
$span = Globals::tracerProvider()->getTracer('probe')->spanBuilder('probe span')
    ->setSpanKind(SpanKind::KIND_CLIENT)
    ->setParent($unit->storeInContext(Context::getRoot()))
    ->startSpan();
$span->setAttribute('url.full', 'https://api.example.com/hooks?token=' . getenv('PROBE_SECRET'));
$span->end();
$unit->end();
$tracerProvider = Globals::tracerProvider();
assert($tracerProvider instanceof TracerProviderInterface);
$tracerProvider->forceFlush();
echo 'done';
