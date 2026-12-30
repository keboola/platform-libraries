<?php

declare(strict_types=1);

namespace Keboola\ApiClientBase\Tests\Auth;

use Generator;
use InvalidArgumentException;
use Keboola\ApiClientBase\Auth\BearerTokenAuthenticator;
use Keboola\ApiClientBase\Auth\ManageApiTokenAuthenticator;
use Keboola\ApiClientBase\Auth\RequestAuthenticatorInterface;
use Keboola\ApiClientBase\Auth\StorageApiTokenAuthenticator;
use PHPUnit\Framework\TestCase;
use SensitiveParameterValue;
use Throwable;

class TokenNotInTraceTest extends TestCase
{
    /**
     * @return Generator<string, array{class-string<RequestAuthenticatorInterface>}>
     */
    public static function tokenAuthenticatorProvider(): Generator
    {
        yield 'bearer' => [BearerTokenAuthenticator::class];
        yield 'storage' => [StorageApiTokenAuthenticator::class];
        yield 'manage' => [ManageApiTokenAuthenticator::class];
    }

    /**
     * @param class-string<RequestAuthenticatorInterface> $class
     * @dataProvider tokenAuthenticatorProvider
     */
    public function testRefusedTokenIsNotKeptInTheTrace(string $class): void
    {
        $ignoreArgs = (string) ini_get('zend.exception_ignore_args');
        ini_set('zend.exception_ignore_args', '0');
        try {
            new $class("refused-token\n");
            self::fail('The token was accepted.');
        } catch (Throwable $e) {
            self::assertInstanceOf(InvalidArgumentException::class, $e);
            $arguments = [];
            foreach ($e->getTrace() as $frame) {
                $arguments = array_merge($arguments, $frame['args'] ?? []);
            }
        } finally {
            ini_set('zend.exception_ignore_args', $ignoreArgs);
        }

        // the constructor frame is there and hides its argument
        self::assertNotEmpty(array_filter($arguments, static fn($a) => $a instanceof SensitiveParameterValue));
        array_walk_recursive($arguments, static function ($argument): void {
            if (is_string($argument)) {
                self::assertStringNotContainsString('refused-token', $argument);
            }
        });
    }
}
