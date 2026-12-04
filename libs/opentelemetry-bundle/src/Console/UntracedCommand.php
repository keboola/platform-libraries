<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Console;

use Attribute;

/**
 * On a class: every command of the class and of the classes that extend it. On a method: the command that the method
 * defines. The command gets no root span while KBC_OTEL_TRACE_CLI is unset (record 0036).
 */
#[Attribute(Attribute::TARGET_CLASS | Attribute::TARGET_METHOD)]
final class UntracedCommand
{
}
