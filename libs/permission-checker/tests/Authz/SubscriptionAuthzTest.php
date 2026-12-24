<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Tests\Authz;

use Generator;
use Keboola\PermissionChecker\Authz\AuthzCheck;
use Keboola\PermissionChecker\Authz\SubscriptionOperation;
use Keboola\PermissionChecker\BranchType;
use Keboola\PermissionChecker\Check\Notification\CanModifySubscriptions;
use Keboola\PermissionChecker\Check\Notification\CanViewSubscriptions;
use Keboola\PermissionChecker\Exception\PermissionDeniedException;
use Keboola\PermissionChecker\StorageApiToken;
use Keboola\StorageApiBranch\Factory\AuthType;
use Keboola\StorageApiBranch\StorageApiToken as BaseStorageApiToken;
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

    public function testReadingAsksAboutTheProject(): void
    {
        $questions = array_map(static fn($c) => $c->toArray(), (new CanViewSubscriptions())->getAuthzChecks());

        self::assertSame([['action' => 'notification:subscription:list']], $questions);
    }

    public static function provideReaders(): Generator
    {
        yield 'read-only member' => [['admin' => ['role' => 'readOnly']]];
        yield 'token without a role' => [[]];
        yield 'custom role beside a role' => [['isCustomRoleToken' => true, 'admin' => ['role' => 'guest']]];
    }

    /**
     * @param array<string, mixed> $detail
     * @dataProvider provideReaders
     */
    public function testRuleLetsEveryoneRead(array $detail): void
    {
        $this->expectNotToPerformAssertions();

        (new CanViewSubscriptions())->checkPermissions($this->token($detail));
    }

    public function testRuleRefusesCustomRolesWithoutARole(): void
    {
        $this->expectException(PermissionDeniedException::class);
        (new CanViewSubscriptions())->checkPermissions($this->token(['isCustomRoleToken' => true]));
    }

    /**
     * @param array<string, mixed> $detail
     */
    private function token(array $detail): StorageApiToken
    {
        return StorageApiToken::fromTokenInterface(new BaseStorageApiToken(
            ['owner' => ['id' => 123, 'features' => []], ...$detail],
            'token',
            AuthType::STORAGE_TOKEN,
        ));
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
