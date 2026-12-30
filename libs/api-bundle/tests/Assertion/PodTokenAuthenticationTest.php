<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Tests\Assertion;

use Generator;
use Keboola\ApiBundle\DependencyInjection\Configuration;
use Keboola\ApiBundle\Exception\ContextualAuthenticationException;
use Keboola\ApiBundle\Security\ApplicationToken\ManageApiClientFactory;
use Keboola\ApiBundle\Security\AttributeAuthenticator;
use Keboola\ApiBundle\Security\StorageApiToken\Assertion\AssertionExchangeException;
use Keboola\ApiBundle\Security\StorageApiToken\Assertion\AssertionExchangerInterface;
use Keboola\ApiBundle\Security\StorageApiToken\Assertion\AssertionStorageApiToken;
use Keboola\ApiBundle\Security\StorageApiToken\Assertion\AssertionTokenFactory;
use Keboola\ApiBundle\Security\StorageApiToken\PodIdentity;
use Keboola\ApiBundle\Security\StorageApiToken\RequestToken;
use Keboola\ApiBundle\Security\StorageApiToken\RequestTokenType;
use Keboola\ApiBundle\Security\StorageApiToken\StorageApiToken;
use Keboola\ApiBundle\Security\StorageApiToken\StorageApiTokenAuthenticator;
use Keboola\ApiBundle\Security\StorageApiToken\StorageApiTokenFactory;
use Keboola\ApiBundle\StorageApiClient\StorageClientApiFactory;
use Keboola\ApiBundle\StorageApiClient\StorageClientRequestFactory;
use Keboola\ApiClientBase\Auth\RequestAuthenticatorInterface;
use Keboola\CommonExceptions\ExceptionWithContextInterface;
use LogicException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Psr\Log\AbstractLogger;
use Psr\Log\NullLogger;
use Stringable;
use Symfony\Component\Config\Definition\Exception\InvalidConfigurationException;
use Symfony\Component\Config\Definition\Processor;
use Symfony\Component\HttpFoundation\Request;
use Symfony\Component\HttpKernel\Exception\HttpException;
use Symfony\Component\Security\Core\Exception\AuthenticationException;
use Symfony\Component\VarDumper\Cloner\VarCloner;
use Symfony\Component\VarDumper\Dumper\CliDumper;

/**
 * The token of a Kubernetes pod with each setting of the assertion switches.
 */
class PodTokenAuthenticationTest extends TestCase
{
    private const EXCHANGE = '/manage/internal/auth-bridge/assertions/exchange';
    private const SENDER_CHECK = '/manage/tokens/verify';
    private const STORAGE_VERIFY = '/v2/storage/tokens/verify';

    private const OFF = 'off';
    private const PODS = 'pods';
    private const FULL = 'full';
    private const OFF_REFUSING_PODS = 'off-refusing';
    private const FULL_REFUSING_PODS = 'full-refusing';

    private const MODES = ['switches off' => self::OFF, 'pods only' => self::PODS, 'full switch' => self::FULL];

    private static FakeConnection $connection;
    private static string $workDir;

    /** @var array<string, AssertionTestingKernel> */
    private array $kernels = [];

    public static function setUpBeforeClass(): void
    {
        require_once __DIR__ . '/Controllers.php';
        self::$connection = new FakeConnection();
        self::$workDir = sys_get_temp_dir() . '/' . uniqid('pod-kernel-', true);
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
        foreach ($this->kernels as $kernel) {
            $kernel->shutdown();
        }
        $this->kernels = [];
    }

    public static function provideModes(): Generator
    {
        yield 'switches off' => [self::OFF];
        yield 'pods only' => [self::PODS];
        yield 'full switch' => [self::FULL];
    }

    public static function provideExchangingModes(): Generator
    {
        yield 'pods only' => [self::PODS];
        yield 'full switch' => [self::FULL];
    }

    #[DataProvider('provideModes')]
    public function testPlatformPodOfAJobStaysItsOwnCredentialOnARouteWhichTakesIt(string $mode): void
    {
        self::$connection->setScenario(['detail' => ['principalKind' => 'jobPlatformPod']]);
        $podToken = $this->podToken();

        foreach ([
                JobPlatformPodController::class,
                PodFirstAttributeController::class,
                PodSecondAttributeController::class,
            ] as $controller
        ) {
            $token = $this->authenticate($mode, $this->createPodRequest($controller, $podToken));

            self::assertNotInstanceOf(AssertionStorageApiToken::class, $token, $controller);
            self::assertSame($podToken, $token->getTokenValue(), $controller);
        }
    }

    public static function providePlatformPodProjectHeaders(): Generator
    {
        $headers = [
            'no header' => [null, null],
            'project of the pod' => ['42', null],
            'empty header' => ['', null],
            'another project' => ['43', 403],
            'not a project' => ['nonsense', 400],
        ];
        foreach (self::MODES as $mode) {
            foreach ($headers as $name => [$header, $code]) {
                yield "$mode, $name" => [$mode, $header, $code];
            }
        }
    }

    #[DataProvider('providePlatformPodProjectHeaders')]
    public function testProjectHeaderOfAPlatformPodHasToNameItsProject(string $mode, ?string $header, ?int $code): void
    {
        self::$connection->setScenario(['detail' => ['principalKind' => 'jobPlatformPod']]);
        $podToken = $this->podToken();
        $headers = ['Authorization' => 'Bearer ' . $podToken];
        if ($header !== null) {
            $headers['X-KBC-ProjectId'] = $header;
        }
        $request = $this->createRequest(JobPlatformPodController::class, $headers);

        if ($code === null) {
            self::assertSame($podToken, $this->authenticate($mode, $request)->getTokenValue());
        } else {
            self::assertSame($code, $this->captureFailure($mode, $request)->getCode());
        }
        self::assertSame([self::STORAGE_VERIFY], $this->getPaths());
    }

    /**
     * The other attribute of these controllers does not take the platform pod, so nothing is left to try.
     */
    #[DataProvider('provideModes')]
    public function testPlatformPodOfAnotherProjectIsRefusedBesideAnotherAttribute(string $mode): void
    {
        self::$connection->setScenario(['detail' => ['principalKind' => 'jobPlatformPod']]);

        foreach ([PodFirstAttributeController::class, PodSecondAttributeController::class] as $controller) {
            $failure = $this->captureFailure($mode, $this->createRequest($controller, [
                'Authorization' => 'Bearer ' . $this->podToken(),
                'X-KBC-ProjectId' => '43',
            ]));

            self::assertSame(403, $failure->getCode(), $controller);
        }
    }

    /**
     * A bearer which is not recognised as the token of a pod reaches the ordinary verification.
     */
    public function testProjectHeaderHoldsWhereOnlyTheVerificationNamesThePlatformPod(): void
    {
        self::$connection->setScenario(['detail' => ['principalKind' => 'jobPlatformPod']]);
        $headers = ['Authorization' => 'Bearer opaque-pod-credential'];

        $failure = $this->captureFailure(self::OFF, $this->createRequest(
            JobPlatformPodController::class,
            $headers + ['X-KBC-ProjectId' => '43'],
        ));
        $token = $this->authenticate(self::OFF, $this->createRequest(
            JobPlatformPodController::class,
            $headers + ['X-KBC-ProjectId' => '42'],
        ));

        self::assertSame(403, $failure->getCode());
        self::assertSame('opaque-pod-credential', $token->getTokenValue());
    }

    #[DataProvider('provideExchangingModes')]
    public function testAppPodIsExchangedOnARouteWhichTakesThePlatformPod(string $mode): void
    {
        self::$connection->setScenario(['detail' => ['principalKind' => 'appPod']]);
        $podToken = $this->podToken();

        $token = $this->authenticate($mode, $this->createPodRequest(JobPlatformPodController::class, $podToken));

        self::assertInstanceOf(AssertionStorageApiToken::class, $token);
        self::assertSame([self::STORAGE_VERIFY, self::EXCHANGE], $this->getPaths());
        self::assertStringStartsWith('kbc_txn_', $token->getTokenValue());
    }

    public static function providePodsRefusedOnAnOptedInRoute(): Generator
    {
        foreach (self::MODES as $name => $mode) {
            yield "component pod, $name" => [$mode, ['principalKind' => 'jobComponentPod'], 403];
            yield "unknown kind, $name" => [$mode, ['principalKind' => 'somethingNew'], 403];
            yield "not a pod according to Storage, $name" => [$mode, [], 401];
        }
        yield 'app pod, switches off' => [self::OFF, ['principalKind' => 'appPod'], 403];
    }

    /**
     * @param array<string, mixed> $detail
     */
    #[DataProvider('providePodsRefusedOnAnOptedInRoute')]
    public function testOtherPodIsRefusedOnARouteWhichTakesThePlatformPod(
        string $mode,
        array $detail,
        int $code,
    ): void {
        self::$connection->setScenario(['detail' => $detail]);
        $podToken = $this->podToken();

        $failure = $this->captureFailure($mode, $this->createPodRequest(JobPlatformPodController::class, $podToken));

        self::assertSame($code, $failure->getCode());
        if ($code === 403) {
            self::assertSame(['errorCode' => 'auth.podIdentityRefused'], $this->getContext($failure));
        }
        self::assertSame([self::STORAGE_VERIFY], $this->getPaths());
    }

    #[DataProvider('provideExchangingModes')]
    public function testAppPodIsExchangedWithoutAProjectAndOnlyTheAssertionIsUsed(string $mode): void
    {
        $podToken = $this->podToken();
        $request = $this->createPodRequest(StorageController::class, $podToken);

        $token = $this->authenticate($mode, $request);
        self::assertInstanceOf(AssertionStorageApiToken::class, $token);
        $this->createFactory($mode, $request, $token)->createClientWrapper()->getBasicClient()->apiGet('jobs');

        $requests = self::$connection->getRequests();
        self::assertSame([self::EXCHANGE, '/v2/storage/jobs'], $this->getPaths());
        self::assertSame('Bearer ' . $podToken, $requests[0]['headers']['x-subject-token']);
        self::assertSame('Bearer own-service-jwt', $requests[0]['headers']['x-kubernetes-authorization']);
        self::assertSame(['purpose' => 'vault'], json_decode($requests[0]['body'], true));
        self::assertStringStartsWith('Bearer kbc_txn_', $requests[1]['headers']['authorization']);
        self::assertStringNotContainsString($podToken, (string) json_encode($requests[1]));
        self::assertSame('42', $token->getProjectId());
        self::assertTrue($token->isCustomRoleToken());
        self::assertFalse($token->isAdminToken());
        self::assertNull($token->getRole());

        $dump = (new CliDumper())->dump((new VarCloner())->cloneVar($token), true);
        self::assertIsString($dump);
        self::assertStringNotContainsString($podToken, $dump);
    }

    public static function provideRoutesAndCredentialsWithoutAnyCall(): Generator
    {
        foreach (self::MODES as $name => $mode) {
            yield "Storage token header, $name" => [$mode, 'X-StorageApi-Token', StorageController::class];
            yield "Storage token header on an opted-in route, $name" => [
                $mode, 'X-StorageApi-Token', JobPlatformPodController::class,
            ];
            yield "Authorization without a scheme, $name" => [$mode, 'Authorization', StorageController::class];
        }
        yield 'bearer, switches off' => [self::OFF, 'Bearer', StorageController::class];
        yield 'bearer on a pass-on route, switches off' => [self::OFF, 'Bearer', PassOnController::class];
    }

    /**
     * @param class-string $controller
     */
    #[DataProvider('provideRoutesAndCredentialsWithoutAnyCall')]
    public function testPodTokenIsRefusedWithoutAnyCall(string $mode, string $carrier, string $controller): void
    {
        $headers = $carrier === 'Bearer'
            ? ['Authorization' => 'Bearer ' . $this->podToken()]
            : [$carrier => $this->podToken()];

        $failure = $this->captureFailure($mode, $this->createRequest($controller, $headers));

        self::assertSame(403, $failure->getCode());
        self::assertSame(['errorCode' => 'auth.podIdentityRefused'], $this->getContext($failure));
        self::assertSame([], $this->getPaths());
    }

    public static function provideValuesHoldingAPodToken(): Generator
    {
        $modes = [
            'switches off' => self::OFF,
            'switches off, refusing pods' => self::OFF_REFUSING_PODS,
            'full switch, refusing pods' => self::FULL_REFUSING_PODS,
        ];
        $lists = [
            'two pod tokens' => 'Bearer %1$s,%1$s',
            'a pod token after another JWT' => 'Bearer user.jwt.sig,%1$s',
            'a pod token before another JWT' => 'Bearer %1$s,user.jwt.sig',
            'a pod token after an assertion' => 'Bearer kbc_txn_head.body.sig,%1$s',
            'a pod token in a list without a scheme' => 'user.jwt.sig,%1$s',
            'a pod token with a trailing dot' => 'Bearer %1$s.',
            'a pod token with a part after it' => 'Bearer %1$s.x',
        ];
        foreach ($modes as $modeName => $mode) {
            foreach ($lists as $listName => $list) {
                yield "$listName, $modeName" => [$mode, $list];
            }
        }
    }

    #[DataProvider('provideValuesHoldingAPodToken')]
    public function testAValueHoldingAPodTokenIsRefusedLikeThePodToken(string $mode, string $list): void
    {
        $request = $this->createRequest(StorageController::class, [
            'Authorization' => sprintf($list, $this->podToken()),
        ]);

        $failure = $this->captureFailure($mode, $request);

        self::assertSame(403, $failure->getCode());
        self::assertSame(['errorCode' => 'auth.podIdentityRefused'], $this->getContext($failure));
        self::assertNull($failure->getPrevious());
        self::assertSame([], $this->getPaths());
    }

    public static function provideValuesInTheStorageTokenHeader(): Generator
    {
        $values = [
            'two pod tokens' => '%1$s,%1$s',
            'a pod token after another JWT' => 'user.jwt.sig,%1$s',
            'a pod token with a trailing dot' => '%1$s.',
            'a pod token with a part after it' => '%1$s.x',
        ];
        foreach (self::MODES as $modeName => $mode) {
            foreach ($values as $valueName => $value) {
                yield "$valueName, $modeName" => [$mode, $value];
            }
        }
    }

    #[DataProvider('provideValuesInTheStorageTokenHeader')]
    public function testAValueHoldingAPodTokenInTheStorageTokenHeaderIsRefused(string $mode, string $value): void
    {
        $request = $this->createRequest(StorageController::class, [
            'X-StorageApi-Token' => sprintf($value, $this->podToken()),
        ]);

        $failure = $this->captureFailure($mode, $request);

        self::assertSame(403, $failure->getCode());
        self::assertSame(['errorCode' => 'auth.podIdentityRefused'], $this->getContext($failure));
        self::assertNull($failure->getPrevious());
        self::assertSame([], $this->getPaths());
    }

    public static function provideOrdinaryValues(): Generator
    {
        $claims = rtrim(strtr(base64_encode((string) json_encode(['sub' => '123'])), '+/', '-_'), '=');
        $podClaims = rtrim(strtr(base64_encode((string) json_encode([
            'sub' => 'system:serviceaccount:apps:app-1',
        ])), '+/', '-_'), '=');

        yield 'Storage token' => ['42-10-secret'];
        yield 'access token' => ['kbc_at_secret'];
        yield 'personal access token' => ['kbc_pat_secret'];
        yield 'opaque bearer' => ['oauth-secret'];
        yield 'JWT of a user' => ["head.$claims.signature"];
        yield 'JWT of a user with a trailing dot' => ["head.$claims.signature."];
        yield 'JWT of a user with a part after it' => ["head.$claims.signature.x"];
        yield 'assertion which names a ServiceAccount' => ["kbc_txn_head.$podClaims.signature"];
    }

    #[DataProvider('provideOrdinaryValues')]
    public function testAnOrdinaryCredentialIsNotTakenAsAPodToken(string $value): void
    {
        self::assertFalse(PodIdentity::isPodToken($value));
    }

    public static function provideValuesSentToTheExchange(): Generator
    {
        $lists = [
            'two pod tokens' => 'Bearer %1$s,%1$s',
            'a pod token after another JWT' => 'Bearer user.jwt.sig,%1$s',
            'a pod token before another JWT' => 'Bearer %1$s,user.jwt.sig',
            'a pod token with a trailing dot' => 'Bearer %1$s.',
            'a pod token with a part after it' => 'Bearer %1$s.x',
        ];
        foreach (['pods only' => self::PODS, 'full switch' => self::FULL] as $modeName => $mode) {
            foreach ($lists as $listName => $list) {
                yield "$listName, $modeName" => [$mode, $list];
            }
        }
    }

    #[DataProvider('provideValuesSentToTheExchange')]
    public function testAValueHoldingAPodTokenIsExchangedWholeAndWithoutAProject(string $mode, string $list): void
    {
        self::$connection->setScenario([
            'exchangeFailsAfter' => 0,
            'exchangeStatus' => 401,
            'exchangeCode' => 'manage.invalidToken',
        ]);
        $authorization = sprintf($list, $this->podToken());
        $request = $this->createRequest(StorageController::class, [
            'Authorization' => $authorization,
            'X-KBC-ProjectId' => '42',
        ]);

        $failure = $this->captureFailure($mode, $request);

        self::assertSame(403, $failure->getCode());
        self::assertSame(['errorCode' => 'auth.podIdentityRefused'], $this->getContext($failure));
        self::assertSame([self::EXCHANGE], $this->getPaths());
        $exchange = self::$connection->getRequests()[0];
        self::assertSame($authorization, $exchange['headers']['x-subject-token']);
        self::assertSame(['purpose' => 'vault'], json_decode($exchange['body'], true));
    }

    public static function provideValuesRefusedBeforeTheExchange(): Generator
    {
        foreach (['pods only' => self::PODS, 'full switch' => self::FULL] as $modeName => $mode) {
            // Taken as a received assertion, which needs the identity of its sender.
            yield "a pod token after an assertion, $modeName" => [
                $mode, 'Bearer kbc_txn_head.body.sig,%1$s', 401, null,
            ];
            // Without a scheme the value is a Storage token, which never names a pod.
            yield "a pod token in a list without a scheme, $modeName" => [
                $mode, 'user.jwt.sig,%1$s', 403, ['errorCode' => 'auth.podIdentityRefused'],
            ];
        }
    }

    /**
     * @param ?array<mixed> $context
     */
    #[DataProvider('provideValuesRefusedBeforeTheExchange')]
    public function testAValueHoldingAPodTokenIsRefusedBeforeTheExchange(
        string $mode,
        string $list,
        int $code,
        ?array $context,
    ): void {
        $request = $this->createRequest(StorageController::class, [
            'Authorization' => sprintf($list, $this->podToken()),
            'X-KBC-ProjectId' => '42',
        ]);

        $failure = $this->captureFailure($mode, $request);

        self::assertSame($code, $failure->getCode());
        self::assertSame($context, $this->getContext($failure));
        self::assertSame([], $this->getPaths());
    }

    /**
     * Repeated headers are joined with a space, which no credential may hold.
     */
    #[DataProvider('provideModes')]
    public function testTwoPodTokensSeparatedBySpaceAreRefusedWithoutAnyCall(string $mode): void
    {
        $podToken = $this->podToken();
        $request = $this->createRequest(StorageController::class, [
            'Authorization' => sprintf('Bearer %s, %s', $podToken, $podToken),
        ]);

        $failure = $this->captureFailure($mode, $request);

        self::assertSame(401, $failure->getCode());
        self::assertSame([], $this->getPaths());
    }

    public static function provideOtherCredentials(): Generator
    {
        yield 'Storage token' => [['X-StorageApi-Token' => '42-10-secret'], StorageController::class];
        yield 'OAuth token' => [['Authorization' => 'Bearer oauth-secret'], StorageController::class];
        yield 'assertion-shaped Storage header' => [['X-StorageApi-Token' => '42-10-a.b.c'], StorageController::class];
    }

    /**
     * @param array<string, string> $headers
     * @param class-string $controller
     */
    #[DataProvider('provideOtherCredentials')]
    public function testPodsOnlySwitchLeavesOtherCredentialsAsTheyAre(array $headers, string $controller): void
    {
        $token = $this->authenticate(self::PODS, $this->createRequest($controller, $headers));

        self::assertNotInstanceOf(AssertionStorageApiToken::class, $token);
        self::assertSame([self::STORAGE_VERIFY], $this->getPaths());
    }

    public function testPodsOnlySwitchDoesNotExchangeAProgrammaticToken(): void
    {
        $this->captureFailure(self::PODS, $this->createRequest(StorageController::class, [
            'Authorization' => 'Bearer kbc_pat_secret',
            'X-KBC-ProjectId' => '42',
        ]));

        self::assertNotContains(self::EXCHANGE, $this->getPaths());
    }

    public function testPodsOnlySwitchKeepsTheApplicationIdentityBesideAnotherCredential(): void
    {
        self::$connection->setScenario(['verifyStatus' => 401]);

        $this->authenticateAny(self::PODS, $this->createRequest(StorageFirstController::class, [
            'Authorization' => 'Bearer oauth-secret',
            'X-Kubernetes-Authorization' => 'Bearer caller-jwt',
        ]));

        self::assertSame([self::STORAGE_VERIFY, self::SENDER_CHECK], $this->getPaths());
    }

    #[DataProvider('provideExchangingModes')]
    public function testReceivedAssertionIsVerifiedAfterTheSender(string $mode): void
    {
        $headers = $this->assertionHeaders();

        $token = $this->authenticate($mode, $this->createRequest(StorageController::class, $headers));

        self::assertInstanceOf(AssertionStorageApiToken::class, $token);
        self::assertSame([self::SENDER_CHECK, self::STORAGE_VERIFY], $this->getPaths());
    }

    public function testPodsOnlySwitchNeverTakesARefusedAssertionAsTheSender(): void
    {
        self::$connection->setScenario(['verifyStatus' => 401]);

        foreach ([ApplicationFirstController::class, StorageFirstController::class] as $controller) {
            $failure = $this->captureFailure(
                self::PODS,
                $this->createRequest($controller, $this->assertionHeaders()),
            );

            self::assertSame(401, $failure->getCode());
        }
    }

    public static function provideRefusedPodRequests(): Generator
    {
        yield 'switches off' => [self::OFF, []];
        yield 'pods only' => [self::PODS, [self::EXCHANGE]];
        yield 'full switch' => [self::FULL, [self::EXCHANGE]];
    }

    /**
     * @param list<string> $paths
     */
    #[DataProvider('provideRefusedPodRequests')]
    public function testRefusedPodNeverFallsBackToTheApplicationIdentity(string $mode, array $paths): void
    {
        foreach ([ApplicationFirstController::class, StorageFirstController::class] as $controller) {
            self::$connection->setScenario(['exchangeFailsAfter' => 0, 'exchangeStatus' => 403]);

            $failure = $this->captureFailure($mode, $this->createRequest($controller, [
                'Authorization' => 'Bearer ' . $this->podToken(),
                'X-Kubernetes-Authorization' => 'Bearer caller-jwt',
            ]));

            self::assertSame(403, $failure->getCode(), $controller);
            self::assertSame($paths, $this->getPaths(), $controller);
        }
    }

    #[DataProvider('provideExchangingModes')]
    public function testPlatformPodIsRefusedWhereTheRouteDoesNotTakeIt(string $mode): void
    {
        self::$connection->setScenario(['detail' => ['principalKind' => 'jobPlatformPod']]);

        $failure = $this->captureFailure($mode, $this->createPodRequest(StorageController::class, $this->podToken()));

        self::assertSame(403, $failure->getCode());
        self::assertSame(['errorCode' => 'auth.podIdentityRefused'], $this->getContext($failure));
        self::assertSame([self::EXCHANGE], $this->getPaths());
    }

    public static function provideProjectHeaders(): Generator
    {
        yield 'project of the pod' => ['42', null];
        yield 'empty header' => ['', null];
        yield 'another project' => ['43', 403];
        yield 'not a project' => ['nonsense', 400];
    }

    #[DataProvider('provideProjectHeaders')]
    public function testProjectHeaderOfAnAppPodHasToNameItsProject(string $header, ?int $code): void
    {
        $request = $this->createRequest(StorageController::class, [
            'Authorization' => 'Bearer ' . $this->podToken(),
            'X-KBC-ProjectId' => $header,
        ]);

        if ($code !== null) {
            self::assertSame($code, $this->captureFailure(self::PODS, $request)->getCode());
            return;
        }
        self::assertSame('42', $this->authenticate(self::PODS, $request)->getProjectId());
        self::assertSame(['purpose' => 'vault'], json_decode(self::$connection->getRequests()[0]['body'], true));
    }

    public static function provideExchangeAnswers(): Generator
    {
        yield 'expired token' => [401, 'auth.podTokenExpired', 401, 'auth.podTokenExpired'];
        yield 'ended identity' => [403, 'auth.podIdentityEnded', 403, 'auth.podIdentityEnded'];
        yield 'refused identity' => [403, 'auth.podIdentityRefused', 403, 'auth.podIdentityRefused'];
        yield 'another 401' => [401, 'manage.invalidToken', 403, 'auth.podIdentityRefused'];
        yield 'another 403' => [403, 'manage.forbidden', 403, 'auth.podIdentityRefused'];
        yield 'project required' => [400, 'manage.assertion.projectRequired', 403, 'auth.podIdentityRefused'];
        yield 'expired code with another status' => [403, 'auth.podTokenExpired', 403, 'auth.podIdentityRefused'];
        yield 'server error' => [500, 'some.code', 502, null];
        yield 'maintenance' => [503, 'some.code', 503, null];
    }

    #[DataProvider('provideExchangeAnswers')]
    public function testRefusedExchangeOfAPod(int $status, string $code, int $expected, ?string $errorCode): void
    {
        self::$connection->setScenario([
            'exchangeFailsAfter' => 0,
            'exchangeStatus' => $status,
            'exchangeCode' => $code,
        ]);
        $podToken = $this->podToken();

        $failure = $this->captureFailure(self::PODS, $this->createPodRequest(StorageController::class, $podToken));

        self::assertSame($expected, $failure->getCode());
        self::assertSame($errorCode === null ? null : ['errorCode' => $errorCode], $this->getContext($failure));
        self::assertStringNotContainsString($podToken, (string) $failure->getPrevious());
        self::assertStringNotContainsString('secret upstream text', $failure->getMessage());
    }

    public function testLongRequestRenewsItsAssertionWithThePodToken(): void
    {
        $podToken = $this->podToken();
        $token = $this->authenticate(self::PODS, $this->createPodRequest(StorageController::class, $podToken));
        TestClock::$now += 240;

        self::assertStringEndsWith('.exchange2', $token->getTokenValue());

        $renewal = self::$connection->getRequests()[1];
        self::assertSame('Bearer ' . $podToken, $renewal['headers']['x-subject-token']);
        self::assertSame(['purpose' => 'vault'], json_decode($renewal['body'], true));
    }

    public function testLongRequestFailsOnceThePodTokenHasExpired(): void
    {
        self::$connection->setScenario([
            'exchangeFailsAfter' => 1,
            'exchangeStatus' => 401,
            'exchangeCode' => 'auth.podTokenExpired',
        ]);
        $podToken = $this->podToken();
        $token = $this->authenticate(self::PODS, $this->createPodRequest(StorageController::class, $podToken));
        TestClock::$now += 300;

        // The second use gets the remembered failure.
        foreach ([1, 2] as $use) {
            try {
                $token->getTokenValue();
                self::fail('The expired assertion must not be used.');
            } catch (HttpException $e) {
                self::assertSame(401, $e->getStatusCode(), "use $use");
                self::assertSame('The token of the pod has expired.', $e->getMessage(), "use $use");
                self::assertInstanceOf(ExceptionWithContextInterface::class, $e);
                self::assertSame(['errorCode' => 'auth.podTokenExpired'], $e->getContext(), "use $use");
            }
        }
        self::assertSame([self::EXCHANGE, self::EXCHANGE], $this->getPaths());
    }

    public static function provideLoggedCodes(): Generator
    {
        yield 'error code' => ['manage.assertion.forbidden', 'manage.assertion.forbidden'];
        yield 'code which echoes the token' => ['echo', null];
        yield 'no code' => [null, null];
    }

    #[DataProvider('provideLoggedCodes')]
    public function testRefusedExchangeOfAPodIsLoggedWithoutItsToken(?string $code, ?string $logged): void
    {
        $podToken = $this->podToken();
        $answered = $code === 'echo' ? $podToken : $code;
        $exchanger = $this->createStub(AssertionExchangerInterface::class);
        $exchanger->method('exchange')->willThrowException(
            new AssertionExchangeException('Assertion exchange was refused.', 403, $answered),
        );
        $logger = new class extends AbstractLogger {
            /** @var list<array{mixed, string, array<mixed>}> */
            public array $records = [];

            /**
             * @param array<mixed> $context
             */
            public function log($level, string|Stringable $message, array $context = []): void
            {
                $this->records[] = [$level, (string) $message, $context];
            }
        };
        $factory = new AssertionTokenFactory(
            $exchanger,
            $this->createStub(StorageApiTokenFactory::class),
            $this->createStub(ManageApiClientFactory::class),
            $this->createStub(RequestAuthenticatorInterface::class),
            $logger,
            'vault',
            60,
            TestClock::now(...),
        );

        try {
            $factory->authenticate(new Request(), new RequestToken($podToken, RequestTokenType::OAuthToken));
            self::fail('The exchange is refused.');
        } catch (AuthenticationException) {
        }

        self::assertSame(
            [['warning', 'The exchange of a pod token was refused.', ['status' => 403, 'code' => $logged]]],
            $logger->records,
        );
        self::assertStringNotContainsString($podToken, (string) json_encode($logger->records));
    }

    public static function provideFailedVerifications(): Generator
    {
        yield 'refused by Storage' => [401, 401];
        yield 'forbidden' => [403, 403];
        yield 'Storage in maintenance' => [503, 503];
        yield 'Storage failing' => [500, 502];
        yield 'refused by Storage, a part after the token' => [401, 401, '.x'];
    }

    #[DataProvider('provideFailedVerifications')]
    public function testFailedVerificationOfAPodCarriesNoRequestOfTheHttpClient(
        int $status,
        int $expected,
        string $appended = '',
    ): void {
        self::$connection->setScenario(['verifyStatus' => $status]);
        $podToken = $this->podToken() . $appended;

        $failure = $this->captureFailure(
            self::PODS,
            $this->createPodRequest(JobPlatformPodController::class, $podToken),
        );

        self::assertSame($expected, $failure->getCode());
        self::assertNull($failure->getPrevious());
        self::assertStringNotContainsString($podToken, $failure->getMessage());
        // A refusal of Storage asks the exchange whether the pod has ended.
        self::assertSame(
            $status < 500 ? [self::STORAGE_VERIFY, self::EXCHANGE] : [self::STORAGE_VERIFY],
            $this->getPaths(),
        );
    }

    public static function provideEndedPods(): Generator
    {
        foreach (['pods only' => self::PODS, 'full switch' => self::FULL] as $name => $mode) {
            yield "expired token, $name" => [$mode, 401, 'auth.podTokenExpired'];
            yield "ended identity, $name" => [$mode, 403, 'auth.podIdentityEnded'];
        }
    }

    #[DataProvider('provideEndedPods')]
    public function testEndedAppPodIsNamedOnAnOptedInRoute(string $mode, int $status, string $code): void
    {
        self::$connection->setScenario([
            'verifyStatus' => 401,
            'exchangeFailsAfter' => 0,
            'exchangeStatus' => $status,
            'exchangeCode' => $code,
        ]);

        $failure = $this->captureFailure(
            $mode,
            $this->createPodRequest(JobPlatformPodController::class, $this->podToken()),
        );

        self::assertSame($status, $failure->getCode());
        self::assertSame(['errorCode' => $code], $this->getContext($failure));
        self::assertSame([self::STORAGE_VERIFY, self::EXCHANGE], $this->getPaths());
    }

    public static function provideOtherAnswersToARefusedPod(): Generator
    {
        // Connection refuses the pod of a job at the exchange.
        yield 'refused by the exchange' => [['exchangeFailsAfter' => 0, 'exchangeStatus' => 403]];
        yield 'exchange failing' => [['exchangeFailsAfter' => 0, 'exchangeStatus' => 503]];
        yield 'exchange which issues an assertion' => [[]];
    }

    /**
     * @param array<string, mixed> $exchange
     */
    #[DataProvider('provideOtherAnswersToARefusedPod')]
    public function testRefusalOfStorageStandsWhateverElseTheExchangeSays(array $exchange): void
    {
        self::$connection->setScenario(['verifyStatus' => 401] + $exchange);

        $failure = $this->captureFailure(
            self::PODS,
            $this->createPodRequest(JobPlatformPodController::class, $this->podToken()),
        );

        self::assertSame(401, $failure->getCode());
        self::assertNull($this->getContext($failure));
        self::assertNull($failure->getPrevious());
        self::assertSame([self::STORAGE_VERIFY, self::EXCHANGE], $this->getPaths());
    }

    public function testRefusalOfStorageAsksNoExchangeWithTheSwitchesOff(): void
    {
        self::$connection->setScenario(['verifyStatus' => 401]);

        $failure = $this->captureFailure(
            self::OFF,
            $this->createPodRequest(JobPlatformPodController::class, $this->podToken()),
        );

        self::assertSame(401, $failure->getCode());
        self::assertSame([self::STORAGE_VERIFY], $this->getPaths());
    }

    #[DataProvider('provideExchangingModes')]
    public function testPodBearerDecidesBesideAStorageToken(string $mode): void
    {
        $podToken = $this->podToken();

        $token = $this->authenticate($mode, $this->createRequest(StorageController::class, [
            'Authorization' => 'Bearer ' . $podToken,
            'X-StorageApi-Token' => '42-10-secret',
        ]));

        self::assertInstanceOf(AssertionStorageApiToken::class, $token);
        $requests = self::$connection->getRequests();
        self::assertSame([self::EXCHANGE], $this->getPaths());
        self::assertSame('Bearer ' . $podToken, $requests[0]['headers']['x-subject-token']);
        self::assertStringNotContainsString('42-10-secret', (string) json_encode($requests));
    }

    public function testSchemeOfAPodTokenIsReadInAnyCase(): void
    {
        $request = fn(): Request => $this->createRequest(StorageController::class, [
            'Authorization' => 'bearer ' . $this->podToken(),
        ]);

        self::assertSame(403, $this->captureFailure(self::OFF, $request())->getCode());
        self::assertSame([], $this->getPaths());
        self::assertInstanceOf(AssertionStorageApiToken::class, $this->authenticate(self::PODS, $request()));
    }

    #[DataProvider('provideExchangingModes')]
    public function testLongRequestFailsOnceTheIdentityOfThePodHasEnded(string $mode): void
    {
        self::$connection->setScenario([
            'exchangeFailsAfter' => 1,
            'exchangeStatus' => 403,
            'exchangeCode' => 'auth.podIdentityEnded',
        ]);
        $token = $this->authenticate($mode, $this->createPodRequest(StorageController::class, $this->podToken()));
        TestClock::$now += 300;

        try {
            $token->getTokenValue();
            self::fail('The assertion of an ended identity must not be used.');
        } catch (HttpException $e) {
            self::assertSame(403, $e->getStatusCode());
            self::assertInstanceOf(ExceptionWithContextInterface::class, $e);
            self::assertSame(['errorCode' => 'auth.podIdentityEnded'], $e->getContext());
        }
    }

    public function testEachPodGetsTheAssertionOfItsOwnToken(): void
    {
        $first = $this->podToken();
        $second = $this->podToken('system:serviceaccount:apps:app-2');

        $firstToken = $this->authenticate(self::PODS, $this->createPodRequest(StorageController::class, $first));
        $secondToken = $this->authenticate(self::PODS, $this->createPodRequest(StorageController::class, $second));

        self::assertNotSame($firstToken->getTokenValue(), $secondToken->getTokenValue());
        self::assertSame(
            ['Bearer ' . $first, 'Bearer ' . $second],
            array_column(array_column(self::$connection->getRequests(), 'headers'), 'x-subject-token'),
        );
    }

    public static function provideSwitchesFromTheEnvironment(): Generator
    {
        yield 'pods only' => ['1', '0', null];
        yield 'pods only and refused' => ['1', '1', 'cannot both be true'];
    }

    #[DataProvider('provideSwitchesFromTheEnvironment')]
    public function testSwitchesAreReadFromTheEnvironment(string $pods, string $refuse, ?string $error): void
    {
        $_ENV['TEST_ASSERTION_PODS'] = $pods;
        $_ENV['TEST_ASSERTION_REFUSE_PODS'] = $refuse;
        $kernel = new EnvSwitchesTestingKernel(
            self::$connection->url,
            self::$workDir . '/sa-token',
            false,
            self::$workDir . '/env-' . $pods . $refuse,
        );
        $this->kernels['env'] = $kernel;
        $kernel->boot();

        try {
            if ($error !== null) {
                $this->expectException(LogicException::class);
                $this->expectExceptionMessage($error);
            }
            $authenticator = $kernel->getContainer()->get(AssertionTestingKernel::AUTHENTICATOR_ID);
            assert($authenticator instanceof AttributeAuthenticator);
            $token = $authenticator
                ->authenticate($this->createPodRequest(StorageController::class, $this->podToken()))
                ->getUser();

            self::assertInstanceOf(AssertionStorageApiToken::class, $token);
        } finally {
            unset($_ENV['TEST_ASSERTION_PODS'], $_ENV['TEST_ASSERTION_REFUSE_PODS']);
        }
    }

    /**
     * The request timeout of the Storage client is fixed at two minutes, so the call fails on a closed port.
     * Guzzle reports that and a timeout with the same exception.
     */
    public function testVerificationOfAPodWithoutAnAnswerCarriesNoRequestOfTheHttpClient(): void
    {
        $socket = stream_socket_server('tcp://127.0.0.1:0');
        assert($socket !== false);
        $closedUrl = 'http://' . stream_socket_get_name($socket, false);
        fclose($socket);
        $podToken = $this->podToken();

        $failure = $this->captureFailure(
            self::PODS,
            $this->createPodRequest(JobPlatformPodController::class, $podToken),
            $closedUrl,
        );

        self::assertSame(502, $failure->getCode());
        self::assertNull($failure->getPrevious());
        self::assertStringNotContainsString($podToken, $failure->getMessage());
    }

    public function testPodsOnlySwitchNeedsAPurposeToBuildTheContainer(): void
    {
        $this->expectException(InvalidConfigurationException::class);
        $this->expectExceptionMessage('assertion_purpose is required when assertion_pods_enabled is true.');

        (new Processor())->processConfiguration(new Configuration(), [
            ['pass_on_bearer_enabled' => false, 'assertion_pods_enabled' => true],
        ]);
    }

    public function testPodsOnlySwitchIsOffByDefault(): void
    {
        $config = (new Processor())->processConfiguration(new Configuration(), [
            ['pass_on_bearer_enabled' => false],
        ]);

        self::assertFalse($config['assertion_pods_enabled']);
    }

    public function testPodsOnlySwitchWithoutAPurposeDoesNotStart(): void
    {
        $factory = new AssertionTokenFactory(
            $this->createStub(AssertionExchangerInterface::class),
            $this->createStub(StorageApiTokenFactory::class),
            $this->createStub(ManageApiClientFactory::class),
            $this->createStub(RequestAuthenticatorInterface::class),
            new NullLogger(),
            '',
            60,
            TestClock::now(...),
        );

        $this->expectException(LogicException::class);
        new StorageApiTokenAuthenticator(
            $this->createStub(StorageApiTokenFactory::class),
            false,
            $factory,
            false,
            true,
        );
    }

    public static function provideRefusingRequests(): Generator
    {
        $modes = ['switches off' => self::OFF_REFUSING_PODS, 'full switch' => self::FULL_REFUSING_PODS];
        foreach ($modes as $name => $mode) {
            yield "plain route, $name" => [$mode, StorageController::class];
            yield "route which takes the platform pod, $name" => [$mode, JobPlatformPodController::class];
            yield "route which also takes the application, $name" => [$mode, ApplicationFirstController::class];
        }
    }

    /**
     * @param class-string $controller
     */
    #[DataProvider('provideRefusingRequests')]
    public function testRefusingPodsWinsBeforeAnyCall(string $mode, string $controller): void
    {
        $failure = $this->captureFailure($mode, $this->createRequest($controller, [
            'Authorization' => 'Bearer ' . $this->podToken(),
            'X-Kubernetes-Authorization' => 'Bearer caller-jwt',
        ]));

        self::assertSame(403, $failure->getCode());
        self::assertSame(['errorCode' => 'auth.podIdentityRefused'], $this->getContext($failure));
        self::assertSame([], $this->getPaths());
    }

    public function testRefusingPodsKeepsTheFullSwitchForOtherCredentials(): void
    {
        $token = $this->authenticate(self::FULL_REFUSING_PODS, $this->createRequest(StorageController::class, [
            'X-StorageApi-Token' => '42-10-secret',
        ]));

        self::assertInstanceOf(AssertionStorageApiToken::class, $token);
        self::assertSame([self::EXCHANGE], $this->getPaths());
    }

    public function testRefusingPodsWithThePodsSwitchFailsTheContainerBuild(): void
    {
        $this->expectException(InvalidConfigurationException::class);
        $this->expectExceptionMessage('assertion_pods_enabled and assertion_refuse_pods cannot both be true.');

        (new Processor())->processConfiguration(new Configuration(), [[
            'pass_on_bearer_enabled' => false,
            'assertion_purpose' => 'vault',
            'assertion_pods_enabled' => true,
            'assertion_refuse_pods' => true,
        ]]);
    }

    public function testRefusingPodsIsOffByDefault(): void
    {
        $config = (new Processor())->processConfiguration(new Configuration(), [
            ['pass_on_bearer_enabled' => false],
        ]);

        self::assertFalse($config['assertion_refuse_pods']);
    }

    public function testRefusingPodsWithThePodsSwitchFromTheEnvironmentDoesNotStart(): void
    {
        $this->expectException(LogicException::class);
        $this->expectExceptionMessage('cannot both be true');

        new StorageApiTokenAuthenticator(
            $this->createStub(StorageApiTokenFactory::class),
            false,
            null,
            false,
            true,
            true,
        );
    }

    private function podToken(string $subject = 'system:serviceaccount:apps:app-1'): string
    {
        $claims = (string) json_encode(['sub' => $subject]);

        return 'head.' . rtrim(strtr(base64_encode($claims), '+/', '-_'), '=') . '.signature';
    }

    /**
     * The subject names a ServiceAccount, which must not make the assertion the token of a pod.
     *
     * @return array<string, string>
     */
    private function assertionHeaders(): array
    {
        $claims = (string) json_encode([
            'exp' => TestClock::$now + 100,
            'scope' => 'authority:record',
            'sub' => 'system:serviceaccount:apps:app-1',
        ]);

        return [
            'Authorization' => 'Bearer kbc_txn_head.' . rtrim(strtr(base64_encode($claims), '+/', '-_'), '=') . '.sig',
            'X-KBC-ProjectId' => '42',
            'X-Kubernetes-Authorization' => 'Bearer caller-jwt',
        ];
    }

    /**
     * @param class-string $controller
     */
    private function createPodRequest(string $controller, string $podToken): Request
    {
        return $this->createRequest($controller, ['Authorization' => 'Bearer ' . $podToken]);
    }

    /**
     * @param class-string $controller
     * @param array<string, string> $headers
     */
    private function createRequest(string $controller, array $headers): Request
    {
        $request = new Request(server: ['REMOTE_ADDR' => '203.0.113.7']);
        $request->attributes->set('_controller', new $controller());
        foreach ($headers as $name => $value) {
            $request->headers->set($name, $value);
        }

        return $request;
    }

    /**
     * @return list<string>
     */
    private function getPaths(): array
    {
        return array_column(self::$connection->getRequests(), 'path');
    }

    /**
     * @return ?array<mixed>
     */
    private function getContext(AuthenticationException $e): ?array
    {
        return $e instanceof ContextualAuthenticationException ? $e->getContext() : null;
    }

    private function getKernel(string $mode, ?string $connectionUrl = null): AssertionTestingKernel
    {
        $key = $mode . ($connectionUrl === null ? '' : '-unreachable');
        if (!isset($this->kernels[$key])) {
            $this->kernels[$key] = new AssertionTestingKernel(
                $connectionUrl ?? self::$connection->url,
                self::$workDir . '/sa-token',
                $mode === self::FULL || $mode === self::FULL_REFUSING_PODS,
                self::$workDir . '/' . $key,
                $mode === self::PODS,
                $mode === self::OFF_REFUSING_PODS || $mode === self::FULL_REFUSING_PODS,
            );
            $this->kernels[$key]->boot();
        }

        return $this->kernels[$key];
    }

    private function authenticate(string $mode, Request $request): StorageApiToken
    {
        $token = $this->authenticateAny($mode, $request);
        self::assertInstanceOf(StorageApiToken::class, $token);

        return $token;
    }

    private function authenticateAny(string $mode, Request $request, ?string $connectionUrl = null): object
    {
        $authenticator = $this->getKernel($mode, $connectionUrl)->getContainer()
            ->get(AssertionTestingKernel::AUTHENTICATOR_ID);
        assert($authenticator instanceof AttributeAuthenticator);

        return $authenticator->authenticate($request)->getUser();
    }

    private function captureFailure(
        string $mode,
        Request $request,
        ?string $connectionUrl = null,
    ): AuthenticationException {
        try {
            $this->authenticateAny($mode, $request, $connectionUrl);
        } catch (AuthenticationException $e) {
            return $e;
        }
        self::fail('Authentication must fail.');
    }

    private function createFactory(string $mode, Request $request, StorageApiToken $token): StorageClientApiFactory
    {
        $container = $this->getKernel($mode)->getContainer();
        $requestFactory = $container->get(StorageClientRequestFactory::class);
        assert($requestFactory instanceof StorageClientRequestFactory);

        return new StorageClientApiFactory($requestFactory, $request, $token);
    }
}
