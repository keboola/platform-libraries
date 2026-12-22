<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Tests\Assertion;

use Generator;
use GuzzleHttp\Exception\ConnectException;
use GuzzleHttp\Psr7\Request as OutgoingRequest;
use Keboola\ApiBundle\DependencyInjection\Configuration;
use Keboola\ApiBundle\Exception\ContextualAuthenticationException;
use Keboola\ApiBundle\Exception\StorageMaintenanceAuthenticationException;
use Keboola\ApiBundle\Security\ApplicationToken\ApplicationToken;
use Keboola\ApiBundle\Security\ApplicationToken\ManageApiClientFactory;
use Keboola\ApiBundle\Security\AttributeAuthenticator;
use Keboola\ApiBundle\Security\StorageApiToken\Assertion\AssertionExchangerInterface;
use Keboola\ApiBundle\Security\StorageApiToken\Assertion\AssertionStorageApiToken;
use Keboola\ApiBundle\Security\StorageApiToken\Assertion\AssertionTokenFactory;
use Keboola\ApiBundle\Security\StorageApiToken\StorageApiToken;
use Keboola\ApiBundle\Security\StorageApiToken\StorageApiTokenAuthenticator;
use Keboola\ApiBundle\Security\StorageApiToken\StorageApiTokenFactory;
use Keboola\ApiBundle\Security\TokenInterface;
use Keboola\ApiBundle\StorageApiClient\StorageClientApiFactory;
use Keboola\ApiBundle\StorageApiClient\StorageClientRequestFactory;
use Keboola\ApiClientBase\Auth\RequestAuthenticatorInterface;
use Keboola\PermissionChecker\BranchType;
use Keboola\PermissionChecker\Check\RunnerSyncApi\CanRunAction;
use Keboola\PermissionChecker\Check\Vault\CanModifyVariable;
use Keboola\PermissionChecker\Exception\PermissionDeniedException;
use Keboola\PermissionChecker\PermissionChecker;
use Keboola\StorageApi\ClientException;
use Keboola\StorageApi\MaintenanceException;
use Keboola\StorageApiBranch\ClientWrapper;
use Keboola\StorageApiBranch\Factory\AuthType;
use LogicException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Psr\Container\ContainerInterface;
use Psr\Log\NullLogger;
use ReflectionProperty;
use Symfony\Component\Config\Definition\Exception\InvalidConfigurationException;
use Symfony\Component\Config\Definition\Processor;
use Symfony\Component\HttpFoundation\Request;
use Symfony\Component\HttpKernel\Exception\HttpException;
use Symfony\Component\Security\Core\Exception\AuthenticationException;
use Symfony\Component\Security\Core\Exception\CustomUserMessageAuthenticationException;
use Symfony\Component\VarDumper\Cloner\VarCloner;
use Symfony\Component\VarDumper\Dumper\CliDumper;
use Throwable;
use WeakMap;

class AssertionAuthenticationTest extends TestCase
{
    private const EXCHANGE = '/manage/internal/auth-bridge/assertions/exchange';
    private const SENDER_CHECK = '/manage/tokens/verify';
    private const STORAGE_VERIFY = '/v2/storage/tokens/verify';
    private const CLIENT_IP = '203.0.113.7';

    private static FakeConnection $connection;
    private static string $workDir;

    private ?AssertionTestingKernel $kernel = null;

    public static function setUpBeforeClass(): void
    {
        // Several small controllers share one file, so PSR-4 does not find them.
        require_once __DIR__ . '/Controllers.php';
        self::$connection = new FakeConnection();
        self::$workDir = sys_get_temp_dir() . '/' . uniqid('assertion-kernel-', true);
        mkdir(self::$workDir);
        file_put_contents(self::$workDir . '/sa-token', "own-service-jwt\n");
    }

    public static function tearDownAfterClass(): void
    {
        self::$connection->stop();
    }

    protected function setUp(): void
    {
        self::$connection->setScenario([]);
        TestClock::$now = 1_000_000;
    }

    protected function tearDown(): void
    {
        $this->kernel?->shutdown();
    }

    public static function provideOutsideCredentials(): Generator
    {
        yield 'session token' => [
            'headers' => ['Authorization' => 'Bearer kbc_at_secret', 'X-KBC-ProjectId' => '42'],
            'subject' => 'kbc_at_secret',
            'body' => ['purpose' => 'vault', 'projectId' => 42],
        ];
        yield 'personal access token on a pass-on route' => [
            'headers' => ['Authorization' => 'Bearer kbc_pat_secret', 'X-KBC-ProjectId' => '42'],
            'subject' => 'kbc_pat_secret',
            'body' => ['purpose' => 'vault', 'projectId' => 42],
            'controller' => PassOnController::class,
        ];
        yield 'Storage token' => [
            'headers' => ['X-StorageApi-Token' => '42-10-secret'],
            'subject' => '42-10-secret',
            'body' => ['purpose' => 'vault'],
        ];
        yield 'Storage token in Authorization' => [
            'headers' => ['Authorization' => '42-10-secret'],
            'subject' => '42-10-secret',
            'body' => ['purpose' => 'vault'],
        ];
        yield 'OAuth token with a project header' => [
            'headers' => ['Authorization' => 'Bearer oauth-secret', 'X-KBC-ProjectId' => '42'],
            'subject' => 'oauth-secret',
            'body' => ['purpose' => 'vault', 'projectId' => 42],
        ];
        yield 'OAuth token without a project header' => [
            'headers' => ['Authorization' => 'Bearer oauth-secret'],
            'subject' => 'oauth-secret',
            'body' => ['purpose' => 'vault'],
        ];
    }

    /**
     * @param array<string, string> $headers
     * @param array<string, mixed> $body
     * @param class-string $controller
     */
    #[DataProvider('provideOutsideCredentials')]
    public function testOutsideCredentialIsExchangedOnceAndOnlyTheAssertionIsUsed(
        array $headers,
        string $subject,
        array $body,
        string $controller = StorageController::class,
    ): void {
        $request = $this->createRequest($controller, $headers);
        $token = $this->authenticate($request);
        self::assertInstanceOf(AssertionStorageApiToken::class, $token);
        $this->callStorage($request, $token);

        $requests = self::$connection->getRequests();
        self::assertSame(
            [self::EXCHANGE, '/v2/storage/jobs', '/v2/storage/dev-branches/', '/v2/storage/branch/456/components'],
            array_column($requests, 'path'),
        );

        $exchange = $requests[0];
        self::assertSame('Bearer ' . $subject, $exchange['headers']['x-subject-token']);
        self::assertSame('Bearer own-service-jwt', $exchange['headers']['x-kubernetes-authorization']);
        self::assertSame(self::CLIENT_IP, $exchange['headers']['x-kbc-client-ip']);
        self::assertArrayNotHasKey('authorization', $exchange['headers']);
        self::assertSame($body, json_decode($exchange['body'], true));

        foreach (array_slice($requests, 1) as $call) {
            $this->assertSentWithAssertion($call, 'exchange1');
            self::assertStringNotContainsString($subject, (string) json_encode($call));
        }
        self::assertArrayNotHasKey('token', $token->getTokenInfo());
        self::assertStringEndsWith('.exchange1', $token->getTokenValue());
    }

    public static function providePodRequests(): Generator
    {
        $bearer = static fn(string $token): array => ['Authorization' => 'Bearer ' . $token];
        yield 'platform pod on a route which takes it' => [
            $bearer, JobPlatformPodController::class, 'jobPlatformPod', null,
        ];
        yield 'platform pod on any other route' => [$bearer, StorageController::class, 'jobPlatformPod', 403];
        yield 'app pod on a route which takes the platform pod' => [
            $bearer, JobPlatformPodController::class, 'appPod', 403,
        ];
        yield 'not a pod according to Storage' => [$bearer, JobPlatformPodController::class, null, 401];
        // A pod sends its token as a bearer only: the Storage token header takes none.
        yield 'platform pod in the Storage token header' => [
            static fn(string $token): array => ['X-StorageApi-Token' => $token],
            JobPlatformPodController::class,
            'jobPlatformPod',
            403,
        ];
    }

    /**
     * @param callable(string): array<string, string> $headers
     * @param class-string $controller
     */
    #[DataProvider('providePodRequests')]
    public function testPodTokenIsVerifiedAndNeverExchanged(
        callable $headers,
        string $controller,
        ?string $principalKind,
        ?int $refusedWith,
    ): void {
        $claims = (string) json_encode(['sub' => 'system:serviceaccount:jobs:job']);
        $podToken = 'head.' . rtrim(strtr(base64_encode($claims), '+/', '-_'), '=') . '.signature';
        self::$connection->setScenario([
            'detail' => $principalKind === null ? [] : ['principalKind' => $principalKind],
        ]);
        $request = $this->createRequest($controller, $headers($podToken));

        if ($refusedWith !== null) {
            self::assertSame($refusedWith, $this->captureFailure($request)->getCode());
        } else {
            $token = $this->authenticate($request);
            self::assertNotInstanceOf(AssertionStorageApiToken::class, $token);
            self::assertSame($podToken, $token->getTokenValue());
            $this->callStorage($request, $token);
        }

        $paths = array_column(self::$connection->getRequests(), 'path');
        self::assertNotContains(self::EXCHANGE, $paths);
        self::assertSame(self::STORAGE_VERIFY, $paths[0]);
    }

    public static function provideBytesNoHeaderTakes(): Generator
    {
        $podClaims = rtrim(strtr(base64_encode('{"sub":"system:serviceaccount:jobs:job"}'), '+/', '-_'), '=');
        foreach (['switch on' => true, 'switch off' => false] as $switch => $enabled) {
            $bytes = ['control byte' => "\x01", 'line feed' => "\n", 'space' => ' ', 'non-ASCII' => "\xc3\xa9"];
            foreach ($bytes as $n => $b) {
                yield "$n in a bearer, $switch" => [$enabled, 'Authorization', 'Bearer kbc_pat_secret' . $b . 'x'];
                yield "$n in a Storage token, $switch" => [$enabled, 'X-StorageApi-Token', '42-10-secret' . $b . 'x'];
                yield "$n in a pod token, $switch" => [$enabled, 'Authorization', "Bearer head.$podClaims.secret{$b}x"];
            }
        }
    }

    #[DataProvider('provideBytesNoHeaderTakes')]
    public function testCredentialWithOtherBytesIsRefusedBeforeAnyCall(
        bool $enabled,
        string $header,
        string $value,
    ): void {
        $exception = $this->captureFailure(
            $this->createRequest(StorageController::class, [$header => $value, 'X-KBC-ProjectId' => '42']),
            $enabled,
        );

        self::assertSame(401, $exception->getCode());
        self::assertStringNotContainsString('secret', $exception->getMessage());
        self::assertNull($exception->getPrevious());
        // The whole trace is not searched: its frames of the test hold the credential as an argument.
        foreach ($exception->getTrace() as $frame) {
            if (!str_starts_with($frame['class'] ?? '', 'Keboola\\ApiBundle\\Security\\')) {
                continue;
            }
            foreach (array_filter($frame['args'] ?? [], is_string(...)) as $argument) {
                self::assertStringNotContainsString('secret', $argument, $frame['function']);
            }
        }
        self::assertSame([], self::$connection->getRequests());
    }

    public static function provideFailedPodVerification(): Generator
    {
        yield 'refused by Storage' => [401, CustomUserMessageAuthenticationException::class, 401];
        yield 'forbidden' => [403, CustomUserMessageAuthenticationException::class, 403];
        yield 'Storage in maintenance' => [503, MaintenanceException::class, null];
        yield 'Storage failing' => [500, ClientException::class, null];
    }

    /**
     * @param class-string<Throwable> $exceptionClass
     */
    #[DataProvider('provideFailedPodVerification')]
    public function testFailedPodVerificationNeitherExchangesNorShowsTheToken(
        int $verifyStatus,
        string $exceptionClass,
        ?int $code,
    ): void {
        self::$connection->setScenario(['verifyStatus' => $verifyStatus]);
        $podToken = $this->podToken();

        $failure = $this->failPodVerification($podToken);

        self::assertSame($exceptionClass, $failure::class);
        if ($code !== null) {
            self::assertSame($code, $failure->getCode());
        }
        self::assertStringNotContainsString($podToken, $failure->getMessage());
        self::assertSame([self::STORAGE_VERIFY], array_column(self::$connection->getRequests(), 'path'));
    }

    /**
     * The request timeout of the Storage client is fixed at two minutes, so the call fails on a closed port.
     * Guzzle reports that and a timeout with the same exception.
     */
    public function testPodVerificationWithoutAnAnswerNeitherExchangesNorShowsTheToken(): void
    {
        $socket = stream_socket_server('tcp://127.0.0.1:0');
        assert($socket !== false);
        $closedUrl = 'http://' . stream_socket_get_name($socket, false);
        fclose($socket);
        $this->kernel = new AssertionTestingKernel(
            $closedUrl,
            self::$workDir . '/sa-token',
            true,
            self::$workDir . '/unreachable',
        );
        $this->kernel->boot();
        $podToken = $this->podToken();

        $failure = $this->failPodVerification($podToken);

        self::assertSame(ConnectException::class, $failure::class);
        self::assertStringNotContainsString($podToken, $failure->getMessage());
    }

    private function failPodVerification(string $podToken): Throwable
    {
        try {
            $this->authenticate($this->createRequest(JobPlatformPodController::class, [
                'Authorization' => 'Bearer ' . $podToken,
            ]));
        } catch (Throwable $e) {
            return $e;
        }
        self::fail('The verification must fail.');
    }

    public static function provideRoutesWithBothAttributes(): Generator
    {
        yield 'the attribute which takes the pod comes second' => [PodSecondAttributeController::class];
        yield 'the attribute which takes the pod comes first' => [PodFirstAttributeController::class];
    }

    /**
     * @param class-string $controller
     */
    #[DataProvider('provideRoutesWithBothAttributes')]
    public function testOneOfTwoStorageAttributesTakesThePlatformPod(string $controller): void
    {
        self::$connection->setScenario(['detail' => ['principalKind' => 'jobPlatformPod']]);
        $podToken = $this->podToken();

        $token = $this->authenticate($this->createRequest($controller, ['Authorization' => 'Bearer ' . $podToken]));

        self::assertSame($podToken, $token->getTokenValue());
    }

    /**
     * A refused pod must not get through as the service which sent the request.
     */
    public function testRefusedPodNeverFallsBackToTheApplicationIdentity(): void
    {
        foreach ([ApplicationFirstController::class, StorageFirstController::class] as $controller) {
            self::$connection->setScenario(['detail' => ['principalKind' => 'appPod']]);

            $exception = $this->captureFailure($this->createRequest($controller, [
                'Authorization' => 'Bearer ' . $this->podToken(),
                'X-Kubernetes-Authorization' => 'Bearer caller-jwt',
            ]));

            self::assertSame(403, $exception->getCode());
            self::assertSame([self::STORAGE_VERIFY], array_column(self::$connection->getRequests(), 'path'));
        }
    }

    private function podToken(): string
    {
        $claims = (string) json_encode(['sub' => 'system:serviceaccount:jobs:job']);

        return 'head.' . rtrim(strtr(base64_encode($claims), '+/', '-_'), '=') . '.signature';
    }

    public function testClientIpSentWithAnOutsideCredentialIsIgnored(): void
    {
        $this->authenticate($this->createRequest(StorageController::class, [
            'X-StorageApi-Token' => '42-10-secret',
            'X-KBC-Client-Ip' => '198.51.100.1',
        ]));

        self::assertSame(self::CLIENT_IP, self::$connection->getRequests()[0]['headers']['x-kbc-client-ip']);
    }

    public function testRequestAuthenticatorSendsAssertionAndServiceIdentity(): void
    {
        $token = $this->authenticate($this->createRequest(StorageController::class, [
            'X-StorageApi-Token' => '42-10-secret',
        ]));

        $outgoing = $token->createRequestAuthenticator()(new OutgoingRequest('GET', 'http://job-queue'));

        self::assertStringStartsWith('Bearer kbc_txn_', $outgoing->getHeaderLine('Authorization'));
        self::assertSame('Bearer own-service-jwt', $outgoing->getHeaderLine('X-Kubernetes-Authorization'));
        self::assertSame('42', $outgoing->getHeaderLine('X-KBC-ProjectId'));
        // Connection reads the address on the exchange of a credential only.
        self::assertSame('', $outgoing->getHeaderLine('X-KBC-Client-Ip'));
    }

    public function testSeveralAttributesExchangeOnce(): void
    {
        $this->authenticate($this->createRequest(TwoFeatureController::class, [
            'X-StorageApi-Token' => '42-10-secret',
        ]));

        self::assertSame([self::EXCHANGE], array_column(self::$connection->getRequests(), 'path'));
    }

    public function testEveryRequestGetsItsOwnAssertion(): void
    {
        $first = $this->authenticate($this->createRequest(StorageController::class, [
            'X-StorageApi-Token' => '42-10-first',
        ]));
        $second = $this->authenticate($this->createRequest(StorageController::class, [
            'X-StorageApi-Token' => '42-10-first',
        ]));

        self::assertNotSame($first->getTokenValue(), $second->getTokenValue());
        self::assertCount(2, self::$connection->getRequests());
    }

    public static function provideRefusedExchange(): Generator
    {
        yield 'invalid credential' => ['upstream' => 401, 'expected' => 401];
        yield 'forbidden' => ['upstream' => 403, 'expected' => 403];
        yield 'server error' => ['upstream' => 500, 'expected' => 502];
        yield 'maintenance' => ['upstream' => 503, 'expected' => 503];
    }

    #[DataProvider('provideRefusedExchange')]
    public function testRefusedExchangeEndsTheRequest(int $upstream, int $expected): void
    {
        foreach ([ApplicationFirstController::class, StorageFirstController::class] as $controller) {
            self::$connection->setScenario(['exchangeFailsAfter' => 0, 'exchangeStatus' => $upstream]);

            // The service identity on the request would satisfy #[ApplicationTokenAuth].
            $exception = $this->captureFailure($this->createRequest($controller, [
                'Authorization' => 'Bearer kbc_pat_secret',
                'X-KBC-ProjectId' => '42',
                'X-Kubernetes-Authorization' => 'Bearer caller-jwt',
            ]));

            self::assertInstanceOf(AuthenticationException::class, $exception);
            self::assertSame($expected, $exception->getCode());
            self::assertStringNotContainsString('secret upstream text', $exception->getMessage());
            self::assertSame([self::EXCHANGE], array_column(self::$connection->getRequests(), 'path'));
        }
    }

    public function testMissingProjectIsNamedToTheClient(): void
    {
        self::$connection->setScenario([
            'exchangeFailsAfter' => 0,
            'exchangeStatus' => 400,
            'exchangeCode' => 'manage.assertion.projectRequired',
        ]);

        $exception = $this->captureFailure($this->createRequest(StorageController::class, [
            'Authorization' => 'Bearer oauth-secret',
        ]));

        self::assertInstanceOf(ContextualAuthenticationException::class, $exception);
        self::assertSame(400, $exception->getCode());
        self::assertSame(['errorCode' => 'manage.assertion.projectRequired'], $exception->getContext());
        self::assertStringContainsString('X-KBC-ProjectId', $exception->getMessage());
    }

    public function testRepeatedRefusalOfOneRequestKeepsItsAnswer(): void
    {
        self::$connection->setScenario([
            'exchangeFailsAfter' => 0,
            'exchangeStatus' => 400,
            'exchangeCode' => 'manage.assertion.projectRequired',
        ]);
        $request = $this->createRequest(StorageController::class, ['Authorization' => 'Bearer oauth-secret']);

        $first = $this->captureFailure($request);
        $second = $this->captureFailure($request);

        self::assertInstanceOf(ContextualAuthenticationException::class, $first);
        self::assertInstanceOf(ContextualAuthenticationException::class, $second);
        self::assertSame($first->getMessageKey(), $second->getMessageKey());
        self::assertSame($first->getCode(), $second->getCode());
        self::assertSame($first->getContext(), $second->getContext());
        self::assertCount(1, self::$connection->getRequests());
    }

    /**
     * Before PHP 8.3 a WeakMap entry which holds an exception is never collected when the trace
     * arguments hold its key, so no exception is stored under a request.
     */
    public function testRefusalIsRememberedWithoutItsException(): void
    {
        self::$connection->setScenario(['exchangeFailsAfter' => 0]);
        $request = $this->createRequest(StorageController::class, ['X-StorageApi-Token' => '42-10-secret']);

        $this->captureFailure($request);

        self::assertSame([], $this->findStoredExceptions($request));
    }

    public function testFailedRenewalIsRememberedWithoutItsException(): void
    {
        self::$connection->setScenario(['exchangeFailsAfter' => 1]);
        $request = $this->createRequest(StorageController::class, ['X-StorageApi-Token' => '42-10-secret']);
        $token = $this->authenticate($request);
        TestClock::$now += 300;

        try {
            $token->getTokenValue();
            self::fail('The expired assertion must not be used.');
        } catch (HttpException) {
        }

        self::assertSame([], $this->findStoredExceptions($request));
    }

    public function testCredentialWithControlBytesIsRefusedBeforeAnyCall(): void
    {
        $exception = $this->captureFailure($this->createRequest(StorageController::class, [
            'Authorization' => "Bearer kbc_pat_secret\x01",
            'X-KBC-ProjectId' => '42',
        ]));

        self::assertSame(401, $exception->getCode());
        self::assertStringNotContainsString('kbc_pat_secret', (string) $exception);
        self::assertSame([], self::$connection->getRequests());
    }

    public function testDumpOfTheTokenDoesNotShowTheCredential(): void
    {
        $token = $this->authenticate($this->createRequest(StorageController::class, [
            'Authorization' => 'Bearer kbc_pat_original-credential',
            'X-KBC-ProjectId' => '42',
        ]));

        $dump = (new CliDumper())->dump((new VarCloner())->cloneVar($token), true);

        self::assertIsString($dump);
        self::assertStringContainsString('AssertionStorageApiToken', $dump);
        self::assertStringNotContainsString('original-credential', $dump);
    }

    public function testReceivedAssertionIsVerifiedWithOwnIdentity(): void
    {
        $request = $this->createRequest(StorageController::class, $this->assertionHeaders() + [
            'X-KBC-Client-Ip' => '198.51.100.1',
        ]);
        $token = $this->authenticate($request);

        self::assertInstanceOf(AssertionStorageApiToken::class, $token);
        self::assertSame('42', $token->getProjectId());
        self::assertArrayNotHasKey('token', $token->getTokenInfo());

        $requests = self::$connection->getRequests();
        self::assertSame([self::SENDER_CHECK, self::STORAGE_VERIFY], array_column($requests, 'path'));
        self::assertSame('Bearer caller-jwt', $requests[0]['headers']['x-kubernetes-authorization']);
        self::assertSame('Bearer own-service-jwt', $requests[1]['headers']['x-kubernetes-authorization']);
        self::assertSame($this->assertionHeaders()['Authorization'], $requests[1]['headers']['authorization']);
        self::assertSame('42', $requests[1]['headers']['x-kbc-projectid']);
        self::assertArrayNotHasKey('x-kbc-client-ip', $requests[1]['headers']);
    }

    public static function provideRefusedSender(): Generator
    {
        yield 'no identity' => [
            'scenario' => [],
            'headers' => ['X-Kubernetes-Authorization' => null],
            'expected' => 401,
            'paths' => [],
        ];
        yield 'invalid identity' => [
            'scenario' => ['senderStatus' => 401],
            'headers' => [],
            'expected' => 401,
            'paths' => [self::SENDER_CHECK],
        ];
        yield 'missing scope' => [
            'scenario' => ['senderScopes' => ['something:else']],
            'headers' => [],
            'expected' => 403,
            'paths' => [self::SENDER_CHECK],
        ];
        yield 'sender check unavailable' => [
            'scenario' => ['senderStatus' => 500],
            'headers' => [],
            'expected' => 502,
            'paths' => [self::SENDER_CHECK],
        ];
        yield 'no project' => [
            'scenario' => [],
            'headers' => ['X-KBC-ProjectId' => null],
            'expected' => 400,
            'paths' => [self::SENDER_CHECK],
        ];
        yield 'assertion refused by Storage' => [
            'scenario' => ['verifyStatus' => 401],
            'headers' => [],
            'expected' => 401,
            'paths' => [self::SENDER_CHECK, self::STORAGE_VERIFY],
        ];
        yield 'verification unavailable' => [
            'scenario' => ['verifyStatus' => 500],
            'headers' => [],
            'expected' => 502,
            'paths' => [self::SENDER_CHECK, self::STORAGE_VERIFY],
        ];
        yield 'verification in maintenance' => [
            'scenario' => ['verifyStatus' => 503],
            'headers' => [],
            'expected' => 503,
            'paths' => [self::SENDER_CHECK, self::STORAGE_VERIFY],
        ];
        yield 'assertion of another project' => [
            'scenario' => ['projectId' => 43],
            'headers' => [],
            'expected' => 403,
            'paths' => [self::SENDER_CHECK, self::STORAGE_VERIFY],
        ];
    }

    /**
     * @param array<string, mixed> $scenario
     * @param array<string, ?string> $headers
     * @param list<string> $paths
     */
    #[DataProvider('provideRefusedSender')]
    public function testRefusedAssertionNeverFallsBackToTheSender(
        array $scenario,
        array $headers,
        int $expected,
        array $paths,
    ): void {
        foreach ([ApplicationFirstController::class, StorageFirstController::class] as $controller) {
            self::$connection->setScenario($scenario);

            $exception = $this->captureFailure($this->createRequest(
                $controller,
                array_filter(array_merge($this->assertionHeaders(), $headers), is_string(...)),
            ));

            self::assertInstanceOf(AuthenticationException::class, $exception);
            self::assertSame($expected, $exception->getCode());
            // A previous exception of the HTTP client would hold the request with its credentials.
            self::assertNull($exception->getPrevious());
            self::assertSame($paths, array_column(self::$connection->getRequests(), 'path'));
        }
    }

    public function testMaintenanceDuringVerificationKeepsRetryAfter(): void
    {
        self::$connection->setScenario(['verifyStatus' => 503, 'retryAfter' => 30]);
        $request = $this->createRequest(StorageController::class, $this->assertionHeaders());

        // The second refusal of the request is the remembered one.
        foreach ([$this->captureFailure($request), $this->captureFailure($request)] as $exception) {
            self::assertInstanceOf(StorageMaintenanceAuthenticationException::class, $exception);
            self::assertSame(30, $exception->getRetryAfter());
            self::assertNull($exception->getPrevious());
        }
    }

    public function testAssertionWinsOverApplicationIdentityOfTheSender(): void
    {
        foreach ([ApplicationFirstController::class, StorageFirstController::class] as $controller) {
            $token = $this->authenticate($this->createRequest($controller, $this->assertionHeaders()));
            self::assertInstanceOf(AssertionStorageApiToken::class, $token);
        }
    }

    public function testSenderWithoutCallerCredentialStillAuthenticatesAsApplication(): void
    {
        $token = $this->authenticateAny($this->createRequest(StorageFirstController::class, [
            'X-Kubernetes-Authorization' => 'Bearer caller-jwt',
        ]));

        self::assertInstanceOf(ApplicationToken::class, $token);
    }

    public function testAssertionOutsideBearerIsRefused(): void
    {
        $assertion = substr($this->assertionHeaders()['Authorization'], strlen('Bearer '));
        foreach (['X-StorageApi-Token', 'Authorization'] as $header) {
            $exception = $this->captureFailure($this->createRequest(StorageController::class, [
                $header => $assertion,
            ]));

            self::assertSame(401, $exception->getCode());
        }
        self::assertSame([], self::$connection->getRequests());
    }

    public function testEntryServiceRenewsWithTheCredential(): void
    {
        $request = $this->createRequest(StorageController::class, ['X-StorageApi-Token' => '42-10-secret']);
        $token = $this->authenticate($request);
        $client = $this->createFactory($request, $token)->createClientWrapper()->getBasicClient();

        TestClock::$now += 239;
        $client->apiGet('jobs');
        TestClock::$now += 1;
        $client->apiGet('jobs');

        $requests = self::$connection->getRequests();
        self::assertSame(
            [self::EXCHANGE, '/v2/storage/jobs', self::EXCHANGE, '/v2/storage/jobs'],
            array_column($requests, 'path'),
        );
        self::assertSame('Bearer 42-10-secret', $requests[2]['headers']['x-subject-token']);
        $this->assertSentWithAssertion($requests[1], 'exchange1');
        $this->assertSentWithAssertion($requests[3], 'exchange2');
        self::assertStringEndsWith('.exchange2', $token->getTokenValue());
    }

    public function testDownstreamServiceReplacesTheAssertion(): void
    {
        $headers = $this->assertionHeaders();
        $token = $this->authenticate($this->createRequest(StorageController::class, $headers));

        TestClock::$now += 90;
        $token->getTokenValue();

        $requests = self::$connection->getRequests();
        self::assertSame(
            [self::SENDER_CHECK, self::STORAGE_VERIFY, self::EXCHANGE],
            array_column($requests, 'path'),
        );
        self::assertSame($headers['Authorization'], $requests[2]['headers']['x-subject-token']);
        // The purpose of the received assertion, not the one of this service.
        self::assertSame(
            ['purpose' => 'jobQueue', 'projectId' => 42],
            json_decode($requests[2]['body'], true),
        );
    }

    public function testAssertionOfAnAuthorityIsNotReplaced(): void
    {
        $token = $this->authenticate($this->createRequest(
            StorageController::class,
            $this->assertionHeaders('authority:job'),
        ));

        TestClock::$now += 90;
        $token->getTokenValue();

        self::assertSame(
            [self::SENDER_CHECK, self::STORAGE_VERIFY],
            array_column(self::$connection->getRequests(), 'path'),
        );
    }

    public function testRefusedRenewalEndsTheRequest(): void
    {
        self::$connection->setScenario(['exchangeFailsAfter' => 1, 'exchangeStatus' => 401]);
        $token = $this->authenticate($this->createRequest(StorageController::class, [
            'X-StorageApi-Token' => '42-10-secret',
        ]));
        TestClock::$now += 300;

        for ($i = 0; $i < 2; $i++) {
            try {
                $token->getTokenValue();
                self::fail('The expired assertion must not be used.');
            } catch (HttpException $e) {
                self::assertSame(401, $e->getStatusCode());
            }
        }
        self::assertCount(2, self::$connection->getRequests());
    }

    public function testClientGivenAnotherTokenIsNotSentWithTheAssertion(): void
    {
        $request = $this->createRequest(StorageController::class, ['X-StorageApi-Token' => '42-10-secret']);
        $wrapper = $this->createFactory($request, $this->authenticate($request))->createClientWrapper();

        $options = $wrapper->getClientOptionsReadOnly();
        $options->setToken('42-99-minted-by-the-service');
        $options->setAuthType(AuthType::STORAGE_TOKEN);
        (new ClientWrapper($options))->getBasicClient()->apiGet('jobs');

        $headers = self::$connection->getRequests()[1]['headers'];
        self::assertSame('42-99-minted-by-the-service', $headers['x-storageapi-token']);
        self::assertArrayNotHasKey('authorization', $headers);
        self::assertArrayNotHasKey('x-kubernetes-authorization', $headers);
    }

    public function testCredentialsAreNotSentToARedirectTarget(): void
    {
        $other = new FakeConnection();
        try {
            self::$connection->setScenario(['redirectTo' => $other->url . '/target']);
            $request = $this->createRequest(StorageController::class, ['X-StorageApi-Token' => '42-10-secret']);
            $this->createFactory($request, $this->authenticate($request))
                ->createClientWrapper()
                ->getBasicClient()
                ->apiGet('redirect');

            $headers = $other->getRequests()[0]['headers'];
            self::assertArrayNotHasKey('authorization', $headers);
            self::assertArrayNotHasKey('x-kubernetes-authorization', $headers);
        } finally {
            $other->stop();
        }
    }

    public static function provideRoles(): Generator
    {
        yield 'read-only is narrowed' => ['role' => 'readOnly', 'canModify' => false];
        yield 'writable role is not' => ['role' => 'admin', 'canModify' => true];
    }

    #[DataProvider('provideRoles')]
    public function testServiceReadingTheRoleNarrowsItsAnswer(string $role, bool $canModify): void
    {
        self::$connection->setScenario(['role' => $role]);
        $checker = new PermissionChecker();

        $tokens = [
            'exchanged PAT' => $this->authenticate($this->createRequest(StorageController::class, [
                'Authorization' => 'Bearer kbc_pat_secret',
                'X-KBC-ProjectId' => '42',
            ])),
            'received assertion' => $this->authenticate(
                $this->createRequest(StorageController::class, $this->assertionHeaders()),
            ),
        ];

        foreach ($tokens as $path => $token) {
            self::assertSame($role, $token->getRole(), $path);
            try {
                $checker->checkPermissions($token, new CanModifyVariable(null));
                $allowed = true;
            } catch (PermissionDeniedException) {
                $allowed = false;
            }
            self::assertSame($canModify, $allowed, $path);
        }
    }

    public static function provideComponentGrants(): Generator
    {
        yield 'custom role without grants' => [
            'detail' => ['isCustomRoleToken' => true],
            'canRun' => false,
        ];
        yield 'custom role granting another component' => [
            'detail' => ['isCustomRoleToken' => true, 'componentAccess' => ['keboola.other']],
            'canRun' => false,
        ];
        yield 'custom role granting the component' => [
            'detail' => ['isCustomRoleToken' => true, 'componentAccess' => ['keboola.wanted']],
            'canRun' => true,
        ];
        yield 'detail without a role and without grants' => [
            'detail' => ['isCustomRoleToken' => true],
            'canRun' => false,
            'role' => null,
        ];
        yield 'detail without a role granting the component' => [
            'detail' => ['isCustomRoleToken' => true, 'componentAccess' => ['keboola.wanted']],
            'canRun' => true,
            'role' => null,
        ];
    }

    /**
     * @param array<string, mixed> $detail
     */
    #[DataProvider('provideComponentGrants')]
    public function testNarrowedCredentialIsRefusedByAComponentCheck(
        array $detail,
        bool $canRun,
        ?string $role = 'admin',
    ): void {
        self::$connection->setScenario(['detail' => $detail, 'role' => $role]);
        $checker = new PermissionChecker();

        $tokens = [
            'exchanged PAT' => $this->authenticate($this->createRequest(StorageController::class, [
                'Authorization' => 'Bearer kbc_pat_secret',
                'X-KBC-ProjectId' => '42',
            ])),
            'received assertion' => $this->authenticate(
                $this->createRequest(StorageController::class, $this->assertionHeaders()),
            ),
        ];

        foreach ($tokens as $path => $token) {
            self::assertSame($role, $token->getRole(), $path);
            try {
                $checker->checkPermissions($token, new CanRunAction(BranchType::DEV, 'keboola.wanted'));
                $allowed = true;
            } catch (PermissionDeniedException) {
                $allowed = false;
            }
            self::assertSame($canRun, $allowed, $path);
        }
    }

    public function testExpiredAssertionIsRefusedWithoutAnyExchange(): void
    {
        $headers = $this->assertionHeaders();
        TestClock::$now += 100;

        $exception = $this->captureFailure($this->createRequest(StorageController::class, $headers));

        self::assertSame(401, $exception->getCode());
        self::assertSame([self::SENDER_CHECK], array_column(self::$connection->getRequests(), 'path'));
    }

    public function testNearlyExpiredAssertionIsVerifiedBeforeItIsReplaced(): void
    {
        self::$connection->setScenario(['exchangeFailsAfter' => 0]);
        $headers = $this->assertionHeaders();
        TestClock::$now += 99;

        $token = $this->authenticate($this->createRequest(StorageController::class, $headers));

        self::assertSame(
            [self::SENDER_CHECK, self::STORAGE_VERIFY],
            array_column(self::$connection->getRequests(), 'path'),
        );
        // The replacement happens on the first use, and its refusal ends the request there.
        $this->expectException(HttpException::class);
        $token->getTokenValue();
    }

    public function testUnreadableServiceIdentityEndsAReceivedAssertionWith502(): void
    {
        $tokenPath = self::$workDir . '/sa-token';
        rename($tokenPath, $tokenPath . '.away');
        try {
            $exception = $this->captureFailure(
                $this->createRequest(StorageController::class, $this->assertionHeaders()),
            );
        } finally {
            rename($tokenPath . '.away', $tokenPath);
        }

        self::assertInstanceOf(AuthenticationException::class, $exception);
        self::assertSame(502, $exception->getCode());
        self::assertSame([self::SENDER_CHECK], array_column(self::$connection->getRequests(), 'path'));
    }

    public function testSwitchOffKeepsTheVerifyAndResolvePaths(): void
    {
        // A kbc_txn_ bearer is an ordinary bearer for the bundle: no sender check, no exchange.
        $request = $this->createRequest(StorageController::class, $this->assertionHeaders());
        $token = $this->authenticate($request, false);

        self::assertNotInstanceOf(AssertionStorageApiToken::class, $token);
        self::assertSame([self::STORAGE_VERIFY], array_column(self::$connection->getRequests(), 'path'));
        self::assertArrayNotHasKey(
            'x-kubernetes-authorization',
            self::$connection->getRequests()[0]['headers'],
        );

        self::$connection->setScenario([]);
        $token = $this->authenticateAny($this->createRequest(ApplicationFirstController::class, [
            'X-Kubernetes-Authorization' => 'Bearer caller-jwt',
            'Authorization' => 'Bearer oauth-secret',
        ]), false);

        self::assertInstanceOf(ApplicationToken::class, $token);
        self::assertSame([self::SENDER_CHECK], array_column(self::$connection->getRequests(), 'path'));
    }

    public static function provideUnusablePurposes(): Generator
    {
        yield 'missing' => ['purpose' => null];
        yield 'empty' => ['purpose' => ''];
        yield 'not on the list' => ['purpose' => 'authority:job'];
    }

    #[DataProvider('provideUnusablePurposes')]
    public function testUnusablePurposeIsRefused(?string $purpose): void
    {
        $factory = new AssertionTokenFactory(
            $this->createStub(AssertionExchangerInterface::class),
            $this->createStub(StorageApiTokenFactory::class),
            $this->createStub(ManageApiClientFactory::class),
            $this->createStub(RequestAuthenticatorInterface::class),
            new NullLogger(),
            $purpose,
            60,
            TestClock::now(...),
        );

        $this->expectException(LogicException::class);
        new StorageApiTokenAuthenticator($this->createStub(StorageApiTokenFactory::class), false, $factory, true);
    }

    public function testEnablingWithoutPurposeFailsTheContainerBuild(): void
    {
        $this->expectException(InvalidConfigurationException::class);
        $this->expectExceptionMessage('assertion_purpose is required');

        (new Processor())->processConfiguration(new Configuration(), [
            ['pass_on_bearer_enabled' => false, 'assertion_enabled' => true],
        ]);
    }

    /**
     * @return array{Authorization: string, X-KBC-ProjectId: string, X-Kubernetes-Authorization: string}
     */
    private function assertionHeaders(string $scope = 'jobQueue'): array
    {
        $claims = (string) json_encode(['exp' => TestClock::$now + 100, 'scope' => $scope]);
        $payload = rtrim(strtr(base64_encode($claims), '+/', '-_'), '=');

        return [
            'Authorization' => 'Bearer kbc_txn_head.' . $payload . '.signature',
            'X-KBC-ProjectId' => '42',
            'X-Kubernetes-Authorization' => 'Bearer caller-jwt',
        ];
    }

    /**
     * @return list<class-string> Classes of the exceptions reachable from what is stored under the request.
     */
    private function findStoredExceptions(Request $request): array
    {
        $factory = $this->getContainer()->get(AssertionTokenFactory::class);
        assert($factory instanceof AssertionTokenFactory);
        $results = (new ReflectionProperty(AssertionTokenFactory::class, 'results'))->getValue($factory);
        assert($results instanceof WeakMap);
        self::assertTrue(isset($results[$request]));

        $found = [];
        $seen = [];
        $queue = [$results[$request]];
        while ($queue !== []) {
            $value = array_pop($queue);
            if (is_object($value)) {
                if (isset($seen[spl_object_id($value)])) {
                    continue;
                }
                $seen[spl_object_id($value)] = true;
                if ($value instanceof Throwable) {
                    $found[] = $value::class;
                    continue;
                }
                $value = (array) $value;
            }
            if (is_array($value)) {
                array_push($queue, ...array_values($value));
            }
        }

        return $found;
    }

    /**
     * @param class-string $controller
     * @param array<string, string> $headers
     */
    private function createRequest(string $controller, array $headers): Request
    {
        $request = new Request(server: ['REMOTE_ADDR' => self::CLIENT_IP]);
        $request->attributes->set('_controller', new $controller());
        foreach ($headers as $name => $value) {
            $request->headers->set($name, $value);
        }

        return $request;
    }

    private function getContainer(bool $assertionEnabled = true): ContainerInterface
    {
        if ($this->kernel === null) {
            $this->kernel = new AssertionTestingKernel(
                self::$connection->url,
                self::$workDir . '/sa-token',
                $assertionEnabled,
                self::$workDir . ($assertionEnabled ? '/on' : '/off'),
            );
            $this->kernel->boot();
        }

        $container = $this->kernel->getContainer()->get('test.service_container');
        assert($container instanceof ContainerInterface);

        return $container;
    }

    private function authenticate(Request $request, bool $assertionEnabled = true): StorageApiToken
    {
        $token = $this->authenticateAny($request, $assertionEnabled);
        assert($token instanceof StorageApiToken);

        return $token;
    }

    private function authenticateAny(Request $request, bool $assertionEnabled = true): TokenInterface
    {
        $authenticator = $this->getContainer($assertionEnabled)->get(AssertionTestingKernel::AUTHENTICATOR_ID);
        assert($authenticator instanceof AttributeAuthenticator);
        $token = $authenticator->authenticate($request)->getUser();
        assert($token instanceof StorageApiToken || $token instanceof ApplicationToken);

        return $token;
    }

    private function captureFailure(Request $request, bool $assertionEnabled = true): Throwable
    {
        try {
            $this->authenticateAny($request, $assertionEnabled);
        } catch (AuthenticationException $e) {
            return $e;
        }
        self::fail('Authentication must fail.');
    }

    private function createFactory(Request $request, object $token): StorageClientApiFactory
    {
        $requestFactory = $this->getContainer()->get(StorageClientRequestFactory::class);
        assert($requestFactory instanceof StorageClientRequestFactory);
        assert($token instanceof StorageApiToken);

        return new StorageClientApiFactory($requestFactory, $request, $token);
    }

    private function callStorage(Request $request, StorageApiToken $token): void
    {
        $wrapper = $this->createFactory($request, $token)->createClientWrapper();
        $wrapper->getBasicClient()->apiGet('jobs');
        $wrapper->getClientForBranch('456')->apiGet('components');
    }

    /**
     * @param array{path: string, headers: array<string, string>, body: string} $call
     */
    private function assertSentWithAssertion(array $call, string $expectedSuffix): void
    {
        self::assertStringStartsWith('Bearer kbc_txn_', $call['headers']['authorization']);
        self::assertStringEndsWith('.' . $expectedSuffix, $call['headers']['authorization']);
        self::assertSame('42', $call['headers']['x-kbc-projectid']);
        self::assertSame('Bearer own-service-jwt', $call['headers']['x-kubernetes-authorization']);
        self::assertArrayNotHasKey('x-kbc-client-ip', $call['headers']);
        self::assertArrayNotHasKey('x-storageapi-token', $call['headers']);
    }
}
