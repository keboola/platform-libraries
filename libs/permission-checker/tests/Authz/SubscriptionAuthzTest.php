<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Tests\Authz;

use Generator;
use Keboola\PermissionChecker\Authz\AuthzCheck;
use Keboola\PermissionChecker\Authz\SubscriptionOperation;
use Keboola\PermissionChecker\BranchType;
use Keboola\PermissionChecker\Check\Notification\CanModifySubscriptions;
use LogicException;
use PHPUnit\Framework\TestCase;

class SubscriptionAuthzTest extends TestCase
{
    public static function provideQuestions(): Generator
    {
        yield 'create on the default branch' => [
            new CanModifySubscriptions(
                BranchType::DEFAULT,
                SubscriptionOperation::CREATE,
                AuthzCheck::DEFAULT_BRANCH,
            ),
            ['action' => 'notification:subscription:create', 'branchId' => 'default'],
        ];
        yield 'delete on a branch' => [
            new CanModifySubscriptions(BranchType::DEV, SubscriptionOperation::DELETE, '456'),
            ['action' => 'notification:subscription:delete', 'branchId' => 456],
        ];
    }

    /**
     * @param array<string, int|string> $question
     * @dataProvider provideQuestions
     */
    public function testAsksAboutTheBranch(CanModifySubscriptions $check, array $question): void
    {
        $questions = array_map(static fn($c) => $c->toArray(), $check->getAuthzChecks());

        self::assertSame([$question], $questions);
    }

    public function testWithoutAnOperationTheRuleDecides(): void
    {
        self::assertSame([], (new CanModifySubscriptions(BranchType::DEV))->getAuthzChecks());
    }

    public static function provideHalfQuestions(): Generator
    {
        yield 'operation without a branch' => [SubscriptionOperation::CREATE, null];
        yield 'branch without an operation' => [null, 456];
    }

    /**
     * @dataProvider provideHalfQuestions
     */
    public function testHalfOfTheQuestionIsAMistake(?SubscriptionOperation $operation, ?int $branchId): void
    {
        $this->expectException(LogicException::class);
        new CanModifySubscriptions(BranchType::DEV, $operation, $branchId);
    }
}
