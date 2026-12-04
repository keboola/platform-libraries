<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Console;

use Attribute;

/**
 * The command, and every command that extends it, gets no root span while KBC_OTEL_TRACE_CLI is unset (record 0036).
 */
#[Attribute(Attribute::TARGET_CLASS)]
final class UntracedCommand
{
}
