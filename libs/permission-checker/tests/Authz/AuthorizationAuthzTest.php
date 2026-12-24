<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Tests\Authz;

use Generator;
use Keboola\PermissionChecker\Authz\ServiceActionCheckInterface;
use Keboola\PermissionChecker\BranchType;
use Keboola\PermissionChecker\Check\OAuth\CanCreateAuthorization;
use Keboola\PermissionChecker\Check\OAuth\CanModifyAuthorization;
use Keboola\PermissionChecker\Check\OAuth\CanStoreAuthorization;
use LogicException;
use PHPUnit\Framework\TestCase;

class AuthorizationAuthzTest extends TestCase
{
    public static function provideQuestions(): Generator
    {
        yield 'authorize on a branch' => [
            new CanCreateAuthorization(BranchType::DEV, 'keboola.component', '456'),
            ['action' => 'oauth:credential:create', 'branchId' => 456, 'componentId' => 'keboola.component'],
        ];
        yield 'store on the default branch' => [
            new CanStoreAuthorization('keboola.component', 'default'),
            ['action' => 'oauth:credential:create', 'branchId' => 'default', 'componentId' => 'keboola.component'],
        ];
        yield 'delete' => [
            new CanModifyAuthorization(BranchType::DEFAULT, 'keboola.component', 'default'),
            ['action' => 'oauth:credential:delete', 'branchId' => 'default', 'componentId' => 'keboola.component'],
        ];
    }

    /**
     * @param array<string, int|string> $question
     * @dataProvider provideQuestions
     */
    public function testAsksAboutTheComponentOnTheBranch(ServiceActionCheckInterface $check, array $question): void
    {
        $questions = array_map(static fn($c) => $c->toArray(), $check->getAuthzChecks());

        self::assertSame([$question], $questions);
    }

    public function testWithoutAComponentTheRuleDecides(): void
    {
        self::assertSame([], (new CanCreateAuthorization(BranchType::DEV))->getAuthzChecks());
        self::assertSame([], (new CanModifyAuthorization(BranchType::DEV))->getAuthzChecks());
    }

    public static function provideHalfQuestions(): Generator
    {
        foreach ([CanCreateAuthorization::class, CanModifyAuthorization::class] as $check) {
            yield $check . ' without a branch' => [$check, 'keboola.component', null];
            yield $check . ' without a component' => [$check, null, 456];
        }
    }

    /**
     * @param class-string<CanCreateAuthorization|CanModifyAuthorization> $check
     * @dataProvider provideHalfQuestions
     */
    public function testHalfOfTheQuestionIsAMistake(string $check, ?string $componentId, ?int $branchId): void
    {
        $this->expectException(LogicException::class);
        new $check(BranchType::DEV, $componentId, $branchId);
    }
}
