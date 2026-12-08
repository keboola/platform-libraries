<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Tests\Exception;

use Keboola\PermissionChecker\Exception\PermissionDeniedException;
use Keboola\PermissionChecker\Feature;
use Keboola\PermissionChecker\Role;
use PHPUnit\Framework\TestCase;

class PermissionDeniedExceptionTest extends TestCase
{
    public static function provideExceptions(): iterable
    {
        yield 'constructor' => [fn() => new PermissionDeniedException('denied')];
        yield 'missingFeature' => [fn() => PermissionDeniedException::missingFeature(Feature::QUEUE_V2)];
        yield 'missingComponent' => [fn() => PermissionDeniedException::missingComponent('keboola.ex-db')];
        yield 'roleDenied' => [fn() => PermissionDeniedException::roleDenied(Role::READ_ONLY, 'run jobs')];
        yield 'customRoleTokenNotSupported' => [fn() => PermissionDeniedException::customRoleTokenNotSupported()];
    }

    /**
     * @dataProvider provideExceptions
     * @param callable(): PermissionDeniedException $createException
     */
    public function testCodeIsHttpForbidden(callable $createException): void
    {
        self::assertSame(403, $createException()->getCode());
    }
}
