<?php

declare(strict_types=1);

// A method marked with #[WithSpan] that fails. The argument is the path of the autoloader.
require $argv[1];

use OpenTelemetry\API\Instrumentation\WithSpan;
use OpenTelemetry\API\Trace\Span;

// declared in a function, so after Composer has loaded the attribute
$work = new class {
    #[WithSpan('attribute work')]
    public function fail(): void
    {
        throw new RuntimeException('the work failed');
    }
};

try {
    $work->fail();
} catch (RuntimeException) {
}

echo json_encode([
    'preHandler' => ini_get('opentelemetry.attr_pre_handler_function'),
    'postHandler' => ini_get('opentelemetry.attr_post_handler_function'),
    'spanLeft' => Span::getCurrent()->getContext()->isValid(),
]);
