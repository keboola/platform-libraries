<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit;

use PHPUnit\Framework\TestCase;

class ReadmeTest extends TestCase
{
    public function testTheTraceMethodExampleIsTheCodeThatPhpStanAnalyses(): void
    {
        $fixture = (string) file_get_contents(__DIR__ . '/../Support/PhpStan/ReadmeNames.php');
        self::assertSame(1, preg_match('~^        Spans::traceMethod\(\n.*?^        \);\n~ms', $fixture, $match));

        self::assertStringContainsString(
            (string) preg_replace('~^        ~m', '', $match[0]),
            (string) file_get_contents(__DIR__ . '/../../README.md'),
        );
    }
}
