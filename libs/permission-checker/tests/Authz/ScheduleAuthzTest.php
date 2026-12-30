<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Tests\Authz;

use Generator;
use Keboola\PermissionChecker\Authz\ScheduleOperation;
use Keboola\PermissionChecker\Authz\ServiceActionCheckInterface;
use Keboola\PermissionChecker\Check\Scheduler\CanMigrateSchedules;
use Keboola\PermissionChecker\Check\Scheduler\CanModifySchedules;
use Keboola\PermissionChecker\Check\Scheduler\CanViewSchedules;
use PHPUnit\Framework\TestCase;

class ScheduleAuthzTest extends TestCase
{
    public static function provideQuestions(): Generator
    {
        yield 'create' => [new CanModifySchedules(null, ScheduleOperation::CREATE), 'scheduler:schedule:create'];
        yield 'update' => [new CanModifySchedules(null, ScheduleOperation::UPDATE), 'scheduler:schedule:update'];
        yield 'delete' => [new CanModifySchedules(null, ScheduleOperation::DELETE), 'scheduler:schedule:delete'];
        yield 'list' => [new CanViewSchedules(), 'scheduler:schedule:list'];
        yield 'migrate' => [new CanMigrateSchedules(null), 'scheduler:schedule:migrate'];
    }

    /**
     * @dataProvider provideQuestions
     */
    public function testAsksAboutTheProjectOnly(ServiceActionCheckInterface $check, string $action): void
    {
        $questions = array_map(static fn($c) => $c->toArray(), $check->getAuthzChecks());

        self::assertSame([['action' => $action]], $questions);
    }

    public function testModifyWithoutAnOperationKeepsItsRule(): void
    {
        self::assertSame([], (new CanModifySchedules(null))->getAuthzChecks());
    }
}
