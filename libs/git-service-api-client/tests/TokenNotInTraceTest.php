<?php

declare(strict_types=1);

namespace Keboola\GitServiceApiClient\Tests;

use InvalidArgumentException;
use Keboola\GitServiceApiClient\GitServiceApiClient;
use PHPUnit\Framework\TestCase;
use SensitiveParameterValue;
use Throwable;

class TokenNotInTraceTest extends TestCase
{
    public function testRefusedTokenIsNotKeptInTheConstructorFrame(): void
    {
        $ignoreArgs = (string) ini_get('zend.exception_ignore_args');
        ini_set('zend.exception_ignore_args', '0');
        try {
            new GitServiceApiClient('http://example.com', "refused-token\n");
            self::fail('The token was accepted.');
        } catch (Throwable $e) {
            self::assertInstanceOf(InvalidArgumentException::class, $e);
            $frames = array_values(array_filter(
                $e->getTrace(),
                static fn(array $frame): bool => ($frame['class'] ?? '') === GitServiceApiClient::class
                    && $frame['function'] === '__construct',
            ));
        } finally {
            ini_set('zend.exception_ignore_args', $ignoreArgs);
        }

        self::assertCount(1, $frames);
        self::assertInstanceOf(SensitiveParameterValue::class, $frames[0]['args'][1] ?? null);
    }
}
