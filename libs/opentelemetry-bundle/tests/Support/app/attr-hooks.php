<?php

declare(strict_types=1);

// What #[WithSpan] does in a process with the php.ini of the test. Arguments: the autoloader.
require __DIR__ . '/early.php';

use Keboola\OpenTelemetryBundle\Tests\Support\Early\LoadedEarly;
use OpenTelemetry\API\Trace\Span;
use OpenTelemetry\SDK\Trace\ReadableSpanInterface;

use function Keboola\OpenTelemetryBundle\Tests\Support\Early\ranEarly;

// only without php.ini turning the attributes on: the extension would look for the handlers of the SDK before
// Composer can load them
if (getenv('TEST_RUN_EARLY') !== false) {
    ranEarly();
}

// a setting that only ini_get() sees, like the php_admin_value of an FPM pool
$runtimeIni = getenv('TEST_RUNTIME_INI');
if ($runtimeIni !== false) {
    [$name, $value] = explode('=', $runtimeIni, 2);
    ini_set($name, $value);
}

require $argv[1];

$currentSpan = static function (): ?string {
    $span = Span::getCurrent();

    return $span instanceof ReadableSpanInterface ? $span->getName() : null;
};

$enabled = ini_get('opentelemetry.attr_hooks_enabled');
echo json_encode([
    'enabled' => filter_var($enabled, FILTER_VALIDATE_BOOL),
    'pre' => ini_get('opentelemetry.attr_pre_handler_function'),
    'post' => ini_get('opentelemetry.attr_post_handler_function'),
    'loadedEarly' => (new LoadedEarly())->run($currentSpan),
    'ranEarly' => ranEarly($currentSpan),
]);
