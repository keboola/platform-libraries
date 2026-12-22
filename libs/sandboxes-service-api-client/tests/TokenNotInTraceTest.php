<?php

declare(strict_types=1);

namespace Keboola\SandboxesServiceApiClient\Tests;

use InvalidArgumentException;
use Keboola\SandboxesServiceApiClient\Apps\AppsApiClient;
use Keboola\SandboxesServiceApiClient\Sandboxes\SandboxesApiClient;
use PHPUnit\Framework\TestCase;
use SensitiveParameterValue;
use Throwable;

class TokenNotInTraceTest extends TestCase
{
    public function testAppsClientDoesNotKeepARefusedTokenInItsFrame(): void
    {
        $ignoreArgs = (string) ini_get('zend.exception_ignore_args');
        ini_set('zend.exception_ignore_args', '0');
        try {
            new AppsApiClient('http://example.com', "refused-token\n");
            self::fail('The token was accepted.');
        } catch (Throwable $e) {
            self::assertInstanceOf(InvalidArgumentException::class, $e);
            $frames = array_values(array_filter(
                $e->getTrace(),
                static fn(array $frame): bool => ($frame['class'] ?? '') === AppsApiClient::class
                    && $frame['function'] === '__construct',
            ));
        } finally {
            ini_set('zend.exception_ignore_args', $ignoreArgs);
        }

        self::assertCount(1, $frames);
        self::assertInstanceOf(SensitiveParameterValue::class, $frames[0]['args'][1] ?? null);
    }

    public function testSandboxesClientDoesNotKeepARefusedTokenInItsFrame(): void
    {
        $ignoreArgs = (string) ini_get('zend.exception_ignore_args');
        ini_set('zend.exception_ignore_args', '0');
        try {
            new SandboxesApiClient('http://example.com', "refused-token\n");
            self::fail('The token was accepted.');
        } catch (Throwable $e) {
            self::assertInstanceOf(InvalidArgumentException::class, $e);
            $frames = array_values(array_filter(
                $e->getTrace(),
                static fn(array $frame): bool => ($frame['class'] ?? '') === SandboxesApiClient::class
                    && $frame['function'] === '__construct',
            ));
        } finally {
            ini_set('zend.exception_ignore_args', $ignoreArgs);
        }

        self::assertCount(1, $frames);
        self::assertInstanceOf(SensitiveParameterValue::class, $frames[0]['args'][1] ?? null);
    }
}
