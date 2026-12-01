<?php

declare(strict_types=1);

// A stand-in for the console instrumentation that contrib proposes in
// https://github.com/open-telemetry/opentelemetry-php-contrib/pull/661 (head 953a470f): the same hook, span kind,
// scope and raw span name, and the same end, which takes whatever scope is on the top of the stack.
use OpenTelemetry\API\Globals;
use OpenTelemetry\API\Trace\Span;
use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\Context\Context;
use Symfony\Component\Console\Application;
use Symfony\Component\Console\Input\InputInterface;

use function OpenTelemetry\Instrumentation\hook;

hook(
    Application::class,
    'doRun',
    pre: static function (Application $application, array $params): void {
        $input = $params[0];
        assert($input instanceof InputInterface);
        $span = Globals::tracerProvider()->getTracer('io.opentelemetry.contrib.php.symfony_console')
            ->spanBuilder((string) $input->getFirstArgument() ?: 'command')
            ->setSpanKind(SpanKind::KIND_INTERNAL)
            ->startSpan();
        Context::storage()->attach($span->storeInContext(Context::getCurrent()));
    },
    post: static function (): void {
        $scope = Context::storage()->scope();
        if ($scope === null) {
            return;
        }
        $scope->detach();
        Span::fromContext($scope->context())->end();
    },
);
