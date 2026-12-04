<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Console;

use Attribute;
use ReflectionClass;
use Symfony\Component\Console\Attribute\AsCommand;

final class MethodCommandSupport
{
    /**
     * Symfony allows `#[AsCommand]` on a method from 8.1.
     */
    public static function isAvailable(): bool
    {
        $attribute = (new ReflectionClass(AsCommand::class))->getAttributes(Attribute::class)[0] ?? null;

        return $attribute !== null && ($attribute->newInstance()->flags & Attribute::TARGET_METHOD) !== 0;
    }
}
