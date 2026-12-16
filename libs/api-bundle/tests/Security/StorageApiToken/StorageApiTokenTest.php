<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Tests\Security\StorageApiToken;

use GuzzleHttp\Psr7\Request as GuzzleRequest;
use Keboola\ApiBundle\Security\StorageApiToken\StorageApiToken;
use Keboola\ApiClientBase\Auth\BearerTokenAuthenticator;
use Keboola\ApiClientBase\Auth\StorageApiTokenAuthenticator as RawStorageTokenAuthenticator;
use Keboola\StorageApiBranch\Factory\AuthType;
use LogicException;
use PHPUnit\Framework\TestCase;
use RuntimeException;

class StorageApiTokenTest extends TestCase
{
    public function testAccessors(): void
    {
        $token = new StorageApiToken(
            [
                'id' => '123',
                'description' => 'token description',
                'canManageBuckets' => true,
                'canManageTokens' => false,
                'canCreateJobs' => true,
                'owner' => [
                    'id' => '456',
                    'name' => 'my project',
                    'features' => ['foo', 'bar'],
                    'payAsYouGo' => [
                        'purchasedCredits' => 1.23,
                    ],
                    'fileStorageProvider' => 'aws',
                ],
                'admin' => [
                    'samlParameters' => [
                        'userId' => '789',
                    ],
                    'role' => 'admin',
                ],
                'componentAccess' => ['keboola.component'],
            ],
            'tokenValue',
            AuthType::STORAGE_TOKEN,
        );

        self::assertSame('123', $token->getTokenId());
        self::assertSame('tokenValue', $token->getTokenValue());
        self::assertSame('456', $token->getProjectId());
        self::assertSame(['foo', 'bar'], $token->getFeatures());
        self::assertTrue($token->hasFeature('foo'));
        self::assertFalse($token->hasFeature('baz'));
        self::assertSame(1.23, $token->getPayAsYouGoPurchasedCredits());
        self::assertSame('789', $token->getSamlUserId());
        self::assertSame('123', $token->getUserIdentifier());
        self::assertSame('aws', $token->getFileStorageProvider());
        self::assertSame('my project', $token->getProjectName());
        self::assertSame('token description', $token->getTokenDesc());
        self::assertSame('admin', $token->getRole());
        self::assertSame(['admin'], $token->getRoles());
        self::assertSame(['keboola.component'], $token->getAllowedComponents());
        self::assertSame(['canManageBuckets', 'canCreateJobs'], $token->getPermissions());

        self::assertSame(
            [
                'id' => '123',
                'description' => 'token description',
                'canManageBuckets' => true,
                'canManageTokens' => false,
                'canCreateJobs' => true,
                'owner' => [
                    'id' => '456',
                    'name' => 'my project',
                    'features' => ['foo', 'bar'],
                    'payAsYouGo' => [
                        'purchasedCredits' => 1.23,
                    ],
                    'fileStorageProvider' => 'aws',
                ],
                'admin' => [
                    'samlParameters' => [
                        'userId' => '789',
                    ],
                    'role' => 'admin',
                ],
                'componentAccess' => ['keboola.component'],
            ],
            $token->getTokenInfo(),
        );
    }

    public function testNoRoles(): void
    {
        $token = new StorageApiToken(
            [
                'id' => '123',
                'description' => 'token description',
                'owner' => [
                    'id' => '456',
                    'name' => 'my project',
                    'features' => ['foo', 'bar'],
                    'payAsYouGo' => [
                        'purchasedCredits' => 1.23,
                    ],
                    'fileStorageProvider' => 'aws',
                ],
                'admin' => [
                    'samlParameters' => [
                        'userId' => '789',
                    ],
                ],
            ],
            'tokenValue',
            AuthType::STORAGE_TOKEN,
        );

        self::assertNull($token->getRole());
        self::assertSame([], $token->getRoles());
    }

    public function testNoComponentAccessLimits(): void
    {
        $token = new StorageApiToken(
            [
                'id' => '123',
                'owner' => [
                    'id' => '456',
                    'name' => 'my project',
                    'features' => [],
                ],
                'componentAccess' => [],
            ],
            'tokenValue',
            AuthType::STORAGE_TOKEN,
        );

        self::assertSame([], $token->getAllowedComponents());
    }

    public function testAllComponentAccessLimits(): void
    {
        $token = new StorageApiToken(
            [
                'id' => '123',
                'owner' => [
                    'id' => '456',
                    'name' => 'my project',
                    'features' => [],
                ],
            ],
            'tokenValue',
            AuthType::STORAGE_TOKEN,
        );

        self::assertSame(null, $token->getAllowedComponents());
    }

    public function testTokenTypeIsStorageTokenWhenSpecified(): void
    {
        $token = new StorageApiToken(
            ['id' => '123', 'owner' => ['id' => '456', 'features' => []]],
            'tokenValue',
            AuthType::STORAGE_TOKEN,
        );

        self::assertSame(AuthType::STORAGE_TOKEN, $token->getTokenType());
    }

    public function testTokenTypeIsBearerWhenSpecified(): void
    {
        $token = new StorageApiToken(
            ['id' => '123', 'owner' => ['id' => '456', 'features' => []]],
            'oauth-bearer-value',
            AuthType::BEARER,
        );

        self::assertSame(AuthType::BEARER, $token->getTokenType());
    }

    // ---------------------------------------------------------------------------
    // Verified project id (bearer pass-on)
    // ---------------------------------------------------------------------------

    public function testVerifiedProjectIdIsExposedAndUsedAsProjectId(): void
    {
        // The factory cross-checks the header against the token detail's owner.id, so a token built
        // on the pass-on path always carries a matching pair.
        $token = new StorageApiToken(
            ['id' => '123', 'owner' => ['id' => '123', 'features' => []]],
            'kbc_at_secret',
            AuthType::BEARER,
            123,
        );

        self::assertSame(123, $token->getVerifiedProjectId());
        self::assertSame('123', $token->getProjectId());
    }

    public function testProjectIdFallsBackToTokenDetailOwnerWithoutVerifiedProjectId(): void
    {
        $token = new StorageApiToken(
            ['id' => '123', 'owner' => ['id' => '456', 'features' => []]],
            'tokenValue',
            AuthType::STORAGE_TOKEN,
        );

        self::assertNull($token->getVerifiedProjectId());
        self::assertSame('456', $token->getProjectId());
    }

    // ---------------------------------------------------------------------------
    // callingCredential (bearer pass-on, keboola/connection#10101)
    // ---------------------------------------------------------------------------

    public function testCallingCredentialIsExposedFromTokenDetail(): void
    {
        $credential = ['tokenType' => 'BEARER', 'projectId' => 123];
        $token = new StorageApiToken(
            [
                'id' => '123',
                'owner' => ['id' => '123', 'features' => []],
                'callingCredential' => $credential,
            ],
            'kbc_at_secret',
            AuthType::BEARER,
            123,
        );

        self::assertSame($credential, $token->getCallingCredential());
    }

    public function testCallingCredentialIsNullWhenAbsentOrMalformed(): void
    {
        $withoutCredential = new StorageApiToken(
            ['id' => '123', 'owner' => ['id' => '456', 'features' => []]],
            'tokenValue',
            AuthType::STORAGE_TOKEN,
        );
        self::assertNull($withoutCredential->getCallingCredential());

        $malformedCredential = new StorageApiToken(
            ['id' => '123', 'owner' => ['id' => '456', 'features' => []], 'callingCredential' => 'nope'],
            'tokenValue',
            AuthType::STORAGE_TOKEN,
        );
        self::assertNull($malformedCredential->getCallingCredential());
    }

    // ---------------------------------------------------------------------------
    // createRequestAuthenticator – outgoing client helper
    // ---------------------------------------------------------------------------

    public function testCreateRequestAuthenticatorBuildsBearerAuthenticatorForBearerToken(): void
    {
        $token = new StorageApiToken(
            ['id' => '123', 'owner' => ['id' => '456', 'features' => []]],
            'kbc_at_secret',
            AuthType::BEARER,
            123,
        );

        $authenticator = $token->createRequestAuthenticator();

        self::assertInstanceOf(BearerTokenAuthenticator::class, $authenticator);
        $request = $authenticator(new GuzzleRequest('GET', 'https://example.com'));
        self::assertSame('Bearer kbc_at_secret', $request->getHeaderLine('Authorization'));
        self::assertSame('123', $request->getHeaderLine('X-KBC-ProjectId'));
        self::assertSame('', $request->getHeaderLine('X-StorageApi-Token'));
    }

    public function testCreateRequestAuthenticatorBuildsStorageTokenAuthenticatorForStorageToken(): void
    {
        $token = new StorageApiToken(
            ['id' => '123', 'owner' => ['id' => '456', 'features' => []]],
            'legacy-token',
            AuthType::STORAGE_TOKEN,
        );

        $authenticator = $token->createRequestAuthenticator();

        self::assertInstanceOf(RawStorageTokenAuthenticator::class, $authenticator);
        $request = $authenticator(new GuzzleRequest('GET', 'https://example.com'));
        self::assertSame('legacy-token', $request->getHeaderLine('X-StorageApi-Token'));
        self::assertSame('', $request->getHeaderLine('Authorization'));
    }

    // ---------------------------------------------------------------------------
    // getStorageTokenValue – loud guard against bearer-as-storage-token
    // ---------------------------------------------------------------------------

    public function testGetStorageTokenValueReturnsValueForStorageToken(): void
    {
        $token = new StorageApiToken(
            ['id' => '123', 'owner' => ['id' => '456', 'features' => []]],
            'legacy-token',
            AuthType::STORAGE_TOKEN,
        );

        self::assertSame('legacy-token', $token->getStorageTokenValue());
    }

    public function testGetStorageTokenValueFailsLoudlyForBearerToken(): void
    {
        $token = new StorageApiToken(
            ['id' => '123', 'owner' => ['id' => '456', 'features' => []]],
            'kbc_at_secret',
            AuthType::BEARER,
            123,
        );

        try {
            $token->getStorageTokenValue();
            self::fail('Expected LogicException was not thrown.');
        } catch (LogicException $e) {
            self::assertStringContainsString('X-StorageApi-Token', $e->getMessage());
            self::assertStringContainsString('createRequestAuthenticator', $e->getMessage());
            // The bearer value must not leak into the error message.
            self::assertStringNotContainsString('kbc_at_secret', $e->getMessage());
        }
    }

    // ---------------------------------------------------------------------------
    // Secret masking in dumps / serialization
    // ---------------------------------------------------------------------------

    public function testDebugInfoMasksTheTokenValue(): void
    {
        $token = new StorageApiToken(
            ['id' => '123', 'owner' => ['id' => '123', 'features' => []]],
            'kbc_at_secret',
            AuthType::BEARER,
            123,
        );

        $debugInfo = $token->__debugInfo();

        self::assertSame('***', $debugInfo['tokenValue']);
        self::assertStringNotContainsString('kbc_at_secret', (string) var_export($debugInfo, true));
        self::assertSame(AuthType::BEARER, $debugInfo['tokenType']);
        self::assertSame(123, $debugInfo['verifiedProjectId']);
    }

    public function testSerializeRefusesToExposeTheTokenValue(): void
    {
        $token = new StorageApiToken(
            ['id' => '123', 'owner' => ['id' => '123', 'features' => []]],
            'kbc_at_secret',
            AuthType::BEARER,
            123,
        );

        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessage('cannot be serialized');
        serialize($token);
    }
}
