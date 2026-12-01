<?php

declare(strict_types=1);

// A Symfony application that RoadRunner serves, with a runtime and runner of its own, as a service has them.

$_SERVER['APP_RUNTIME_OPTIONS'] = ['disable_dotenv' => true];

require dirname(__DIR__, 3) . '/vendor/autoload_runtime.php';

// tells a test when the worker ends: what is exported before this was not exported by the end of the process
register_shutdown_function(static function (): void {
    file_put_contents(getenv('COLLECTOR_DIRECTORY') . '.ended-' . getmypid(), (string) hrtime(true));
});

return require __DIR__ . '/kernel.php';
