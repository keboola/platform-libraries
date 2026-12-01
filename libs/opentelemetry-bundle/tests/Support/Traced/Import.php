<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Traced;

use Countable;
use OpenTelemetry\API\Instrumentation\WithSpan;

class Import implements Countable, ImportInterface
{
    public function import(string $user, string $password): void
    {
    }

    #[WithSpan('move')]
    public function move(string $prefix, string $target, string $password): void
    {
    }

    public function append(string $first, string ...$rest): void
    {
    }

    public function count(): int
    {
        return 0;
    }
}
