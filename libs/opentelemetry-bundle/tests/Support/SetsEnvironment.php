<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support;

use PHPUnit\Framework\Attributes\After;

trait SetsEnvironment
{
    /** @var array<string, string|false> */
    private array $originalEnvironment = [];

    private function setEnvironment(string $name, string $value): void
    {
        $this->originalEnvironment[$name] ??= getenv($name);
        putenv($name . '=' . $value);
    }

    #[After]
    protected function restoreEnvironment(): void
    {
        foreach ($this->originalEnvironment as $name => $value) {
            putenv($value === false ? $name : $name . '=' . $value);
        }
        $this->originalEnvironment = [];
    }
}
