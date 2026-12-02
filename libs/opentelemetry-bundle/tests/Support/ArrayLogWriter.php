<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support;

use OpenTelemetry\API\Behavior\Internal\LogWriter\LogWriterInterface;

class ArrayLogWriter implements LogWriterInterface
{
    /** @var list<array<mixed>> the context of each record, with its level and message */
    public array $records = [];

    /**
     * @param mixed $level
     * @param array<mixed> $context
     */
    public function write($level, string $message, array $context): void
    {
        $this->records[] = ['level' => $level, 'message' => $message] + $context;
    }
}
