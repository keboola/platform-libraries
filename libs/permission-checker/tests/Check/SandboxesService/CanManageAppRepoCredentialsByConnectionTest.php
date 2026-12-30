<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Tests\Check\SandboxesService;

use Generator;
use Keboola\PermissionChecker\Authz\AuthzClientInterface;
use Keboola\PermissionChecker\Authz\AuthzDecision;
use Keboola\PermissionChecker\Authz\ServiceActionCheckInterface;
use Keboola\PermissionChecker\Check\SandboxesService\CanManageAppRepoCredentials;
use Keboola\PermissionChecker\Check\SandboxesService\CanManageAppRepoCredentialsByConnection;
use Keboola\PermissionChecker\Exception\PermissionDeniedException;
use Keboola\PermissionChecker\PermissionChecker;
use Keboola\StorageApiBranch\StorageApiToken as TokenInterface;
use PHPUnit\Framework\TestCase;

class CanManageAppRepoCredentialsByConnectionTest extends TestCase
{
    public function testOnlyThisCheckAsksConnection(): void
    {
        self::assertNotInstanceOf(ServiceActionCheckInterface::class, new CanManageAppRepoCredentials(1, '123'));

        $checks = (new CanManageAppRepoCredentialsByConnection(1, '123'))->getAuthzChecks();
        self::assertCount(1, $checks);
        self::assertSame(['action' => 'sandboxes:app:credential:manage'], $checks[0]->toArray());
    }

    /** @dataProvider provideStages */
    public function testAppOfAnotherProjectIsRefusedWithoutAQuestion(string $feature): void
    {
        $client = $this->createMock(AuthzClientInterface::class);
        $client->expects(self::never())->method('check');

        $this->expectException(PermissionDeniedException::class);
        $this->expectExceptionMessage('app is from different project');

        (new PermissionChecker($client))->checkPermissions(
            $this->token($feature),
            new CanManageAppRepoCredentialsByConnection(1, '456'),
        );
    }

    /** @dataProvider provideStages */
    public function testAppOfTheProjectIsAskedAbout(string $feature): void
    {
        $client = $this->createMock(AuthzClientInterface::class);
        $client->expects(self::once())->method('check')->willReturn(
            [new AuthzDecision('sandboxes:app:credential:manage', true)],
        );

        (new PermissionChecker($client))->checkPermissions(
            $this->token($feature),
            new CanManageAppRepoCredentialsByConnection(1, '123'),
        );
    }

    public static function provideStages(): Generator
    {
        yield 'shadow' => ['authz-shadow'];
        yield 'enforced' => ['authz-compatible'];
    }

    private function token(string $feature): TokenInterface
    {
        $token = $this->createMock(TokenInterface::class);
        $token->method('getFeatures')->willReturn([$feature]);
        $token->method('getProjectId')->willReturn('123');
        $token->method('getRole')->willReturn('admin');
        $token->method('isAdminToken')->willReturn(true);

        return $token;
    }
}
