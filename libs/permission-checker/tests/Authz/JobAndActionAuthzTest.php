<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Tests\Authz;

use Generator;
use Keboola\PermissionChecker\Authz\AuthzCheck;
use Keboola\PermissionChecker\Authz\AuthzClientInterface;
use Keboola\PermissionChecker\Authz\AuthzDecision;
use Keboola\PermissionChecker\Authz\JobOperation;
use Keboola\PermissionChecker\BranchType;
use Keboola\PermissionChecker\Check\JobQueue\CanRunJob;
use Keboola\PermissionChecker\Check\RunnerSyncApi\CanRunAction;
use Keboola\PermissionChecker\Exception\AuthzUnavailableException;
use Keboola\PermissionChecker\Exception\PermissionDeniedException;
use Keboola\PermissionChecker\PermissionChecker;
use Keboola\PermissionChecker\PermissionCheckInterface;
use Keboola\StorageApiBranch\Factory\AuthType;
use Keboola\StorageApiBranch\StorageApiToken as BaseStorageApiToken;
use LogicException;
use PHPUnit\Framework\TestCase;

class JobAndActionAuthzTest extends TestCase
{
    /** @var list<list<array<string, int|string|bool>>> */
    private array $calls = [];

    public static function provideQuestions(): Generator
    {
        yield 'run on a branch' => [
            new CanRunJob(BranchType::DEV, 'keboola.component', JobOperation::RUN, '456'),
            ['action' => 'queue:job:run', 'branchId' => 456, 'componentId' => 'keboola.component'],
        ];
        yield 'cancel on the default branch' => [
            new CanRunJob(BranchType::DEFAULT, 'keboola.component', JobOperation::CANCEL, AuthzCheck::DEFAULT_BRANCH),
            ['action' => 'queue:job:cancel', 'branchId' => 'default', 'componentId' => 'keboola.component'],
        ];
        yield 'cancel on a stored branch' => [
            new CanRunJob(BranchType::DEV, 'keboola.component', JobOperation::CANCEL, '456'),
            [
                'action' => 'queue:job:cancel',
                'branchId' => 456,
                'componentId' => 'keboola.component',
                'storedBranch' => true,
            ],
        ];
        yield 'sync action' => [
            new CanRunAction(BranchType::DEV, 'keboola.component', 456),
            ['action' => 'sync-actions:action:run', 'branchId' => 456, 'componentId' => 'keboola.component'],
        ];
    }

    /**
     * @param array<string, int|string|bool> $question
     * @dataProvider provideQuestions
     */
    public function testAnswerOfConnectionReplacesTheRule(PermissionCheckInterface $check, array $question): void
    {
        // the rules refuse a read-only token
        $this->checker(true)->checkPermissions($this->token(['queuev2', 'authz-compatible'], 'readOnly'), $check);

        try {
            $this->checker(false)->checkPermissions($this->token(['queuev2', 'authz-compatible'], 'admin'), $check);
            self::fail('A denied action passed');
        } catch (PermissionDeniedException $e) {
            self::assertSame('deniedByAuthorization', $e->getReason());
        }

        self::assertSame([[$question], [$question]], $this->calls);
    }

    public function testProjectWithoutQueueIsRefusedWhateverConnectionWouldSay(): void
    {
        $check = new CanRunJob(BranchType::DEV, 'keboola.component', JobOperation::RUN, 456);

        try {
            $this->checker(true)->checkPermissions($this->token(['authz-compatible'], 'admin'), $check);
            self::fail('A project without the queue passed');
        } catch (PermissionDeniedException $e) {
            self::assertSame('Project does not have feature "queuev2" enabled', $e->getMessage());
        }

        self::assertSame([], $this->calls);
    }

    public function testShadowDoesNotAskAboutAProjectWithoutQueue(): void
    {
        $check = new CanRunJob(BranchType::DEV, 'keboola.component', JobOperation::RUN, 456);

        try {
            $this->checker(true)->checkPermissions($this->token(['authz-shadow'], 'admin'), $check);
            self::fail('A project without the queue passed');
        } catch (PermissionDeniedException $e) {
            self::assertSame('Project does not have feature "queuev2" enabled', $e->getMessage());
        }

        self::assertSame([], $this->calls);
    }

    public function testShadowAsksAboutAProjectWithQueue(): void
    {
        $check = new CanRunJob(BranchType::DEV, 'keboola.component', JobOperation::RUN, 456);

        $this->checker(true)->checkPermissions($this->token(['queuev2', 'authz-shadow'], 'admin'), $check);

        self::assertCount(1, $this->calls);
    }

    public function testChecksWithoutTheirBranchAreRefusedWhereTheAnswerDecides(): void
    {
        $run = new CanRunJob(BranchType::DEV, 'keboola.component');
        $action = new CanRunAction(BranchType::DEV, 'keboola.component');
        self::assertSame([], $run->getAuthzChecks());
        self::assertSame([], $action->getAuthzChecks());

        $token = $this->token(['queuev2', 'authz-compatible'], 'admin');
        foreach ([$run, $action] as $check) {
            try {
                $this->checker(true)->checkPermissions($token, $check);
                self::fail('There is no answer');
            } catch (AuthzUnavailableException) {
            }
        }
        self::assertSame([], $this->calls);
    }

    public function testOperationWithoutABranchIsRefused(): void
    {
        $this->expectException(LogicException::class);

        new CanRunJob(BranchType::DEV, 'keboola.component', JobOperation::RUN);
    }

    public function testBranchWithoutAnOperationIsRefused(): void
    {
        $this->expectException(LogicException::class);

        new CanRunJob(BranchType::DEV, 'keboola.component', branchId: 456);
    }

    private function checker(bool $allowed): PermissionChecker
    {
        $client = $this->createMock(AuthzClientInterface::class);
        $client->method('check')->willReturnCallback(
            function (BaseStorageApiToken $token, array $checks) use ($allowed): array {
                $this->calls[] = array_map(static fn(AuthzCheck $check) => $check->toArray(), $checks);

                return array_map(
                    static fn(AuthzCheck $check) => new AuthzDecision($check->action, $allowed),
                    $checks,
                );
            },
        );

        return new PermissionChecker($client);
    }

    /**
     * @param list<string> $features
     */
    private function token(array $features, string $role): BaseStorageApiToken
    {
        return new class ($features, $role) extends BaseStorageApiToken {
            /** @param list<string> $projectFeatures */
            public function __construct(
                private readonly array $projectFeatures,
                private readonly string $userRole,
            ) {
                parent::__construct([], '', AuthType::STORAGE_TOKEN);
            }

            public function getProjectId(): string
            {
                return '123';
            }

            public function getFeatures(): array
            {
                return $this->projectFeatures;
            }

            public function getRole(): string
            {
                return $this->userRole;
            }

            public function getAllowedComponents(): ?array
            {
                return null;
            }

            public function getPermissions(): array
            {
                return [];
            }

            public function isAdminToken(): bool
            {
                return true;
            }

            public function isCustomRoleToken(): bool
            {
                return false;
            }
        };
    }
}
