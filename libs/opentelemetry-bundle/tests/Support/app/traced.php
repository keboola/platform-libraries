<?php

declare(strict_types=1);

// A script that runs traced work. Arguments: the autoloader. TEST_WITH selects `attribute` or `traceMethod`,
// TEST_OUTCOME how the work ends.
require $argv[1];

use Keboola\OpenTelemetryBundle\Process\ProcessSpan;
use Keboola\OpenTelemetryBundle\Process\SignalExit;
use Keboola\OpenTelemetryBundle\Tests\Support\Traced\Command;
use Keboola\OpenTelemetryBundle\Tracing\Spans;

$notices = [];
set_error_handler(static function (int $type, string $message) use (&$notices): bool {
    $notices[] = $message;

    return true;
}, E_NOTICE | E_WARNING | E_USER_NOTICE | E_USER_WARNING);

Spans::traceMethod(Command::class, 'traced', static fn(): array => ['name' => 'traced work']);
SignalExit::install();
ProcessSpan::start('my-script');

$command = new Command();
$outcome = (string) getenv('TEST_OUTCOME');
if ($outcome === 'secrets') {
    $token = 'kbc_' . 'at_' . str_repeat('SECRETCANARY', 4);
    $command->secrets('https://host.test/?token=SECRET-CANARY-c', $token, [$token]);
    exit(0);
}

register_shutdown_function(static function () use (&$notices): void {
    echo json_encode(['assertions' => ini_get('zend.assertions'), 'notices' => $notices]);
});
if (getenv('TEST_WITH') === 'traceMethod') {
    $outcome === 'uncaught' ? $command->traced('throw') : $command->traced($outcome);
} else {
    $outcome === 'uncaught' ? $command->marked('throw') : $command->marked($outcome);
}
