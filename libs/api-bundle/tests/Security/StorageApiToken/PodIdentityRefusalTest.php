<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Tests\Security\StorageApiToken;

use Generator;
use Keboola\ApiBundle\Attribute\StorageApiTokenAuth;
use Keboola\ApiBundle\Exception\ContextualAuthenticationException;
use Keboola\ApiBundle\Security\StorageApiToken\RequestToken;
use Keboola\ApiBundle\Security\StorageApiToken\RequestTokenType;
use Keboola\ApiBundle\Security\StorageApiToken\StorageApiTokenAuthenticator;
use Keboola\ApiBundle\Security\StorageApiToken\StorageApiTokenFactory;
use Keboola\ApiBundle\StorageApiClient\StorageClientRequestFactory;
use Keboola\ManageApi\Client as ManageApiClient;
use Keboola\StorageApi\Client;
use Keboola\StorageApiBranch\ClientWrapper;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Psr\Log\NullLogger;
use Symfony\Component\HttpFoundation\Request;

class PodIdentityRefusalTest extends TestCase
{
    public static function provideVerifyAnswers(): Generator
    {
        $answers = [
            'no pod' => [[], true, true],
            'app pod' => [['principalKind' => 'appPod'], false, false],
            'job component pod' => [['principalKind' => 'jobComponentPod'], false, false],
            'job platform pod' => [['principalKind' => 'jobPlatformPod'], false, true],
            'unknown kind' => [['principalKind' => 'somethingNew'], false, false],
            'empty kind' => [['principalKind' => ''], false, false],
            'null kind' => [['principalKind' => null], false, false],
        ];
        $credentials = [
            'storage token' => [RequestTokenType::StorageToken, false],
            'oauth bearer' => [RequestTokenType::OAuthToken, false],
            'pass-on bearer' => [RequestTokenType::Programmatic, true],
        ];
        foreach ($credentials as $credential => [$type, $passOnBearer]) {
            foreach ($answers as $name => [$field, $accepted, $acceptedWithOptIn]) {
                yield "$credential, $name" => [$type, $passOnBearer, false, $field, $accepted];
                // A pod sends its token as a bearer only: the Storage token header takes none, opted in or not.
                $optInCounts = $type !== RequestTokenType::StorageToken;
                yield "$credential, $name, opted in" => [
                    $type, $passOnBearer, true, $field, $optInCounts ? $acceptedWithOptIn : $accepted,
                ];
            }
        }
    }

    /**
     * @param array<string, mixed> $field
     */
    #[DataProvider('provideVerifyAnswers')]
    public function testPodIdentityIsRefusedUnlessTheRouteTakesIt(
        RequestTokenType $type,
        bool $passOnBearer,
        bool $optedIn,
        array $field,
        bool $accepted,
    ): void {
        $tokenInfo = ['id' => '1', 'owner' => ['id' => 123]] + $field;
        $client = $this->createMock(Client::class);
        $client->method('verifyToken')->willReturn($tokenInfo);
        $client->method('apiGet')->willReturn($tokenInfo);
        $client->method('getTokenString')->willReturn('token');
        $wrapper = $this->createMock(ClientWrapper::class);
        $wrapper->method('getBasicClient')->willReturn($client);
        $clientFactory = $this->createMock(StorageClientRequestFactory::class);
        $clientFactory->method('createClientWrapper')->willReturn($wrapper);
        $authenticator = new StorageApiTokenAuthenticator(
            new StorageApiTokenFactory($clientFactory, $this->createMock(ManageApiClient::class), new NullLogger()),
            passOnBearerEnabled: true,
        );
        $request = Request::create('https://keboola.com');
        $request->headers->set('X-KBC-ProjectId', '123');

        if (!$accepted) {
            $this->expectExceptionObject(new ContextualAuthenticationException(
                'A pod identity is not allowed to use this route.',
                403,
                ['errorCode' => 'auth.podIdentityRefused'],
            ));
        }

        $token = $authenticator->authenticateToken(
            new StorageApiTokenAuth(passOnBearer: $passOnBearer, acceptJobPlatformPod: $optedIn),
            new RequestToken('token', $type),
            $request,
        );

        self::assertSame('123', $token->getProjectId());
    }
}
