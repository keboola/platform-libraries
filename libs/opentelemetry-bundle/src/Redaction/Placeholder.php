<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Redaction;

/**
 * What replaces a value that was removed, also whole values that could not be processed.
 *
 * @internal
 */
final class Placeholder
{
    public const VALUE = '[redacted]';
}
