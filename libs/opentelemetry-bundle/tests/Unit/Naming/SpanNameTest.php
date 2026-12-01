<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Naming;

use Generator;
use Keboola\OpenTelemetryBundle\Naming\SpanName;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

class SpanNameTest extends TestCase
{
    public static function nameProvider(): Generator
    {
        yield 'known value' => ['value' => 'job.created', 'expected' => 'process job.created'];
        yield 'unknown value' => ['value' => 'SECRET-CANARY', 'expected' => 'process'];
        yield 'value that differs in case' => ['value' => 'Job.Created', 'expected' => 'process'];
        yield 'empty value' => ['value' => '', 'expected' => 'process'];
    }

    #[DataProvider('nameProvider')]
    public function testPutsOnlyAKnownValueIntoTheName(string $value, string $expected): void
    {
        self::assertSame($expected, SpanName::known('process', $value, ['job.created', 'job.deleted']));
    }

    public function testComparesNumericStringsAsStrings(): void
    {
        self::assertSame('process', SpanName::known('process', '1e1', ['10']));
    }
}
