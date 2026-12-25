<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Tests\Check;

use FilesystemIterator;
use Generator;
use Keboola\PermissionChecker\Authz\AppAction;
use Keboola\PermissionChecker\BranchType;
use Keboola\PermissionChecker\Check\CustomRole\RefuseCustomRoleToken;
use Keboola\PermissionChecker\Check\EditorService\CanModifySessions;
use Keboola\PermissionChecker\Check\EditorService\CanReadSessionCredentials;
use Keboola\PermissionChecker\Check\JobQueue\CanRunJob;
use Keboola\PermissionChecker\Check\JobQueue\HasQueueFeature;
use Keboola\PermissionChecker\Check\Notification\CanModifySubscriptions;
use Keboola\PermissionChecker\Check\Notification\CanViewSubscriptions;
use Keboola\PermissionChecker\Check\OAuth\CanCreateAuthorization;
use Keboola\PermissionChecker\Check\OAuth\CanModifyAuthorization;
use Keboola\PermissionChecker\Check\OAuth\CanStoreAuthorization;
use Keboola\PermissionChecker\Check\RunnerSyncApi\CanResolveConfigVariables;
use Keboola\PermissionChecker\Check\RunnerSyncApi\CanRunAction;
use Keboola\PermissionChecker\Check\SandboxesService\CanAccessApps;
use Keboola\PermissionChecker\Check\SandboxesService\CanManageApp;
use Keboola\PermissionChecker\Check\SandboxesService\CanManageAppRepoCredentials;
use Keboola\PermissionChecker\Check\SandboxesService\CanManageAppRepoCredentialsByConnection;
use Keboola\PermissionChecker\Check\Scheduler\CanMigrateSchedules;
use Keboola\PermissionChecker\Check\Scheduler\CanModifySchedules;
use Keboola\PermissionChecker\Check\Scheduler\CanViewSchedules;
use Keboola\PermissionChecker\Check\Vault\CanModifyVariable;
use Keboola\PermissionChecker\Exception\PermissionDeniedException;
use Keboola\PermissionChecker\PermissionCheckInterface;
use Keboola\PermissionChecker\StorageApiToken;
use PHPUnit\Framework\TestCase;
use RecursiveDirectoryIterator;
use RecursiveIteratorIterator;
use SplFileInfo;

/**
 * Every check of the library against every kind of identity. A cell names the branch types the identity is allowed
 * on: `a` any (null), `p` the default branch, `d` a development branch, `-` none.
 */
class IdentityMatrixTest extends TestCase
{
    private const COMPONENT = 'keboola.component';

    private const BRANCHES = ['a' => null, 'p' => BranchType::DEFAULT, 'd' => BranchType::DEV];

    /** Columns of the table. */
    private const IDENTITIES = [
        'admin', 'guest', 'readOnly', 'share', 'developer', 'reviewer', 'productionManager',
        'no role', 'custom roles, with grants', 'custom roles, no grants', 'custom mark with a role',
    ];

    /**
     * Rows: check => [without protected-default-branch, with it], one cell per identity of self::IDENTITIES.
     */
    private const TABLE = [
        CanRunJob::class => [
            ['pd', 'pd', '-', 'pd', 'pd', 'pd', 'pd', 'pd', 'pd', '-', 'pd'],
            ['-', '-', '-', '-', 'd', 'd', 'p', '-', '-', '-', '-'],
        ],
        HasQueueFeature::class => [
            ['a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a'],
            ['a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a'],
        ],
        CanRunAction::class => [
            ['pd', 'pd', '-', 'pd', 'pd', 'pd', 'pd', 'pd', 'pd', '-', 'pd'],
            ['-', '-', '-', '-', 'd', 'd', 'p', '-', '-', '-', '-'],
        ],
        CanResolveConfigVariables::class => [
            ['apd', 'apd', 'apd', 'apd', 'apd', 'apd', 'apd', 'apd', 'apd', '-', 'apd'],
            ['apd', 'apd', 'apd', 'apd', 'apd', 'apd', 'apd', 'apd', 'apd', '-', 'apd'],
        ],
        CanModifySessions::class => [
            ['pd', 'pd', '-', 'pd', 'pd', 'pd', 'pd', 'pd', 'pd', 'pd', 'pd'],
            ['-', '-', '-', '-', 'd', 'd', '-', '-', '-', '-', '-'],
        ],
        CanReadSessionCredentials::class => [
            ['a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a'],
            ['a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a'],
        ],
        CanModifySubscriptions::class => [
            ['apd', 'apd', '-', 'apd', 'apd', 'apd', 'apd', 'apd', '-', '-', 'apd'],
            ['-', '-', '-', '-', 'd', 'd', 'p', '-', '-', '-', '-'],
        ],
        CanCreateAuthorization::class => [
            ['apd', 'apd', '-', 'apd', 'apd', 'apd', 'apd', 'apd', '-', '-', 'apd'],
            ['-', '-', '-', '-', 'd', 'd', 'ap', '-', '-', '-', '-'],
        ],
        CanModifyAuthorization::class => [
            ['apd', 'apd', '-', 'apd', 'apd', 'apd', 'apd', '-', '-', '-', 'apd'],
            ['-', '-', '-', '-', 'd', 'd', 'ap', '-', '-', '-', '-'],
        ],
        CanModifyVariable::class => [
            ['apd', 'apd', '-', 'apd', 'apd', 'apd', 'apd', '-', '-', '-', 'apd'],
            ['-', '-', '-', '-', 'd', 'd', 'ap', '-', '-', '-', '-'],
        ],
        CanMigrateSchedules::class => [
            ['apd', '-', '-', 'apd', '-', '-', '-', 'apd', '-', '-', 'apd'],
            ['-', '-', '-', '-', '-', '-', 'ap', '-', '-', '-', '-'],
        ],
        CanModifySchedules::class => [
            ['apd', '-', '-', 'apd', '-', '-', '-', '-', '-', '-', 'apd'],
            ['-', '-', '-', '-', '-', '-', 'ap', '-', '-', '-', '-'],
        ],
        CanViewSubscriptions::class => [
            ['a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', '-', '-', 'a'],
            ['a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', '-', '-', 'a'],
        ],
        CanStoreAuthorization::class => [
            ['a', 'a', '-', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a'],
            ['a', 'a', '-', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a'],
        ],
        CanViewSchedules::class => [
            ['a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a'],
            ['a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a'],
        ],
        CanAccessApps::class => [
            ['a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a'],
            ['a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a'],
        ],
        CanManageApp::class => [
            ['a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a'],
            ['a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', 'a'],
        ],
        CanManageAppRepoCredentials::class => [
            ['a', 'a', '-', 'a', 'a', 'a', 'a', '-', '-', '-', 'a'],
            ['a', 'a', '-', 'a', 'a', 'a', 'a', '-', '-', '-', 'a'],
        ],
        CanManageAppRepoCredentialsByConnection::class => [
            ['a', 'a', '-', 'a', 'a', 'a', 'a', '-', '-', '-', 'a'],
            ['a', 'a', '-', 'a', 'a', 'a', 'a', '-', '-', '-', 'a'],
        ],
        RefuseCustomRoleToken::class => [
            ['a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', '-', '-', '-'],
            ['a', 'a', 'a', 'a', 'a', 'a', 'a', 'a', '-', '-', '-'],
        ],
    ];

    /** Checks which take no branch type: their cells are `a` or `-`. */
    private const WITHOUT_BRANCH = [
        CanReadSessionCredentials::class,
        CanViewSchedules::class,
        CanViewSubscriptions::class,
        CanStoreAuthorization::class,
        CanAccessApps::class,
        CanManageApp::class,
        CanManageAppRepoCredentials::class,
        CanManageAppRepoCredentialsByConnection::class,
        RefuseCustomRoleToken::class,
        HasQueueFeature::class,
    ];

    /** Checks which need a branch type: they have no `a` cell. */
    private const WITH_A_BRANCH_ONLY = [CanRunJob::class, CanRunAction::class, CanModifySessions::class];

    /** The checks which refuse an identity of custom roles only for having no role. */
    private const REFUSING_FOR_NO_ROLE = [
        CanMigrateSchedules::class,
        CanModifySubscriptions::class,
        CanViewSubscriptions::class,
        CanCreateAuthorization::class,
    ];

    public static function provideCells(): Generator
    {
        foreach (self::TABLE as $check => $projects) {
            foreach ($projects as $protected => $row) {
                foreach (self::IDENTITIES as $column => $identity) {
                    $name = sprintf(
                        '%s, %s%s',
                        substr((string) strrchr($check, '\\'), 1),
                        $identity,
                        $protected ? ', protected project' : '',
                    );
                    yield $name => [$check, $identity, (bool) $protected, $row[$column]];
                }
            }
        }
    }

    /**
     * @dataProvider provideCells
     * @param class-string<PermissionCheckInterface> $check
     */
    public function testCheckAllowsTheIdentityOnTheListedBranches(
        string $check,
        string $identity,
        bool $protected,
        string $expected,
    ): void {
        $branches = self::BRANCHES;
        if (in_array($check, self::WITHOUT_BRANCH, true)) {
            $branches = ['a' => null];
        } elseif (in_array($check, self::WITH_A_BRANCH_ONLY, true)) {
            unset($branches['a']);
        }

        $allowed = '';
        foreach ($branches as $letter => $branchType) {
            try {
                $this->createCheck($check, $branchType)->checkPermissions($this->createToken($identity, $protected));
                $allowed .= $letter;
            } catch (PermissionDeniedException $e) {
                if (str_starts_with($identity, 'custom roles') && in_array($check, self::REFUSING_FOR_NO_ROLE, true)) {
                    self::assertSame(
                        PermissionDeniedException::REASON_CUSTOM_ROLE_TOKEN_WITHOUT_ROLE,
                        $e->getReason(),
                    );
                }
            }
        }

        self::assertSame($expected, $allowed === '' ? '-' : $allowed);
    }

    public function testTableHasEveryCheckOfTheLibrary(): void
    {
        $source = __DIR__ . '/../../src/Check';
        $files = new RecursiveIteratorIterator(
            new RecursiveDirectoryIterator($source, FilesystemIterator::SKIP_DOTS),
        );
        $checks = [];
        foreach ($files as $file) {
            self::assertInstanceOf(SplFileInfo::class, $file);
            $relative = substr($file->getPathname(), strlen($source) + 1, -strlen('.php'));
            $checks[] = 'Keboola\\PermissionChecker\\Check\\' . str_replace('/', '\\', $relative);
        }

        self::assertEqualsCanonicalizing($checks, array_keys(self::TABLE));
    }

    /**
     * @param class-string<PermissionCheckInterface> $check
     */
    private function createCheck(string $check, ?BranchType $branchType): PermissionCheckInterface
    {
        return match ($check) {
            CanRunJob::class => new CanRunJob($branchType ?? BranchType::DEFAULT, self::COMPONENT),
            CanRunAction::class => new CanRunAction($branchType ?? BranchType::DEFAULT, self::COMPONENT),
            CanModifySessions::class => new CanModifySessions($branchType ?? BranchType::DEFAULT),
            CanAccessApps::class => new CanAccessApps(AppAction::DELETE),
            CanManageApp::class => new CanManageApp(1, '123'),
            CanManageAppRepoCredentials::class => new CanManageAppRepoCredentials(1, '123'),
            CanManageAppRepoCredentialsByConnection::class => new CanManageAppRepoCredentialsByConnection(1, '123'),
            CanViewSchedules::class => new CanViewSchedules(),
            CanStoreAuthorization::class => new CanStoreAuthorization(self::COMPONENT, 'default'),
            CanViewSubscriptions::class => new CanViewSubscriptions(),
            CanReadSessionCredentials::class => new CanReadSessionCredentials('123'),
            RefuseCustomRoleToken::class => new RefuseCustomRoleToken(),
            CanResolveConfigVariables::class => new CanResolveConfigVariables(),
            HasQueueFeature::class => new HasQueueFeature(),
            default => new $check($branchType),
        };
    }

    private function createToken(string $identity, bool $protected): StorageApiToken
    {
        $grants = [self::COMPONENT, 'keboola.shared-code', 'keboola.variables'];
        [$role, $isAdmin, $isCustomRole, $components] = match ($identity) {
            'no role' => [null, false, false, null],
            'custom roles, with grants' => [null, false, true, $grants],
            'custom roles, no grants' => [null, false, true, null],
            'custom mark with a role' => ['admin', true, true, $grants],
            default => [$identity, true, false, null],
        };

        return new StorageApiToken(
            features: $protected ? ['queuev2', 'protected-default-branch'] : ['queuev2'],
            role: $role,
            allowedComponents: $components,
            projectId: '123',
            isAdminToken: $isAdmin,
            isCustomRoleToken: $isCustomRole,
        );
    }
}
