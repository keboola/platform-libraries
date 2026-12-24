<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Tests\Assertion;

use Closure;
use Generator;
use Keboola\ApiBundle\Security\AttributeAuthenticator;
use Keboola\ApiBundle\Security\Authz\HttpAuthzCheckClient;
use Keboola\ApiBundle\Security\StorageApiToken\Assertion\AssertionCredential;
use Keboola\ApiBundle\Security\StorageApiToken\Assertion\AssertionStorageApiToken;
use Keboola\ApiBundle\Security\StorageApiToken\StorageApiToken;
use Keboola\ApiClientBase\Auth\RequestAuthenticatorInterface;
use Keboola\PermissionChecker\Authz\AuthzCheck;
use Keboola\PermissionChecker\Authz\VariableOperation;
use Keboola\PermissionChecker\BranchType;
use Keboola\PermissionChecker\Check\Vault\CanModifyVariable;
use Keboola\PermissionChecker\Exception\AuthzComparisonSkippedException;
use Keboola\PermissionChecker\Exception\AuthzSubjectInvalidException;
use Keboola\PermissionChecker\Exception\AuthzUnavailableException;
use Keboola\PermissionChecker\Exception\PermissionDeniedException;
use Keboola\PermissionChecker\PermissionChecker;
use Keboola\StorageApiBranch\Factory\AuthType;
use Keboola\StorageApiBranch\StorageApiToken as BaseStorageApiToken;
use LogicException;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Psr\Http\Message\RequestInterface;
use Psr\Log\AbstractLogger;
use Psr\Log\NullLogger;
use ReflectionProperty;
use RuntimeException;
use stdClass;
use Stringable;
use Symfony\Component\DependencyInjection\ContainerBuilder;
use Symfony\Component\DependencyInjection\Reference;
use Symfony\Component\HttpFoundation\Request;
use Symfony\Component\HttpFoundation\RequestStack;
use Symfony\Component\HttpKernel\Exception\HttpException;
use Throwable;

/**
 * The question to Connection whether an action is allowed.
 */
class AuthzCheckTest extends TestCase
{
    private const CHECK = '/manage/internal/authz/check';
    private const PAT = 'kbc_pat_the-token-the-client-sent';

    private static FakeConnection $connection;
    private static string $workDir;

    /** @var list<AssertionTestingKernel> */
    private array $kernels = [];
    /** @var list<array{message: string, context: array<mixed>}> */
    private array $records = [];

    public static function setUpBeforeClass(): void
    {
        require_once __DIR__ . '/Controllers.php';
        self::$connection = new FakeConnection();
        self::$workDir = sys_get_temp_dir() . '/' . uniqid('authz-kernel-', true);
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
    }

    protected function tearDown(): void
    {
        foreach ($this->kernels as $kernel) {
            $kernel->shutdown();
        }
        $this->kernels = [];
    }

    public static function provideSwitchesWithATypo(): Generator
    {
        yield 'through the bool processor' => ['%env(bool:AUTHZ_CHECK_TEST_SWITCH)%', 'tru'];
        yield 'as it is' => ['%env(AUTHZ_CHECK_TEST_SWITCH)%', 'enabled'];
        yield 'written into the configuration' => ['tru', 'unused'];
    }

    #[DataProvider('provideSwitchesWithATypo')]
    public function testSwitchWhichIsNotABooleanIsRefused(string $setting, string $value): void
    {
        $_ENV['AUTHZ_CHECK_TEST_SWITCH'] = $value;

        $this->expectException(LogicException::class);
        $this->expectExceptionMessage('keboola_api.authz_check_enabled must be a boolean');

        try {
            $this->checker($this->kernel($setting));
        } finally {
            unset($_ENV['AUTHZ_CHECK_TEST_SWITCH']);
        }
    }

    public static function provideSwitchesLeftOff(): Generator
    {
        foreach ([false, 'false', '0', 'off', 'no', '', 0, null] as $value) {
            yield var_export($value, true) => [$value];
        }
    }

    #[DataProvider('provideSwitchesLeftOff')]
    public function testSwitchOffInTheConfigurationRegistersNothing(bool|int|string|null $value): void
    {
        // a checker which cannot take the client stops the build of a service with the switch on
        $kernel = $this->kernel($value, services: static function (ContainerBuilder $container): void {
            $container->register(PermissionChecker::class, CheckerWithOwnConstructor::class);
        });

        self::assertInstanceOf(CheckerWithOwnConstructor::class, $this->checker($kernel));
    }

    public static function provideReceivedCredentials(): Generator
    {
        yield 'a PAT passed on' => [
            PassOnController::class,
            ['Authorization' => 'Bearer ' . self::PAT],
            self::PAT,
            true,
        ];
        yield 'a PAT exchanged for a Storage token' => [
            StorageController::class,
            ['Authorization' => 'Bearer ' . self::PAT],
            self::PAT,
            true,
        ];
        yield 'a Storage token' => [StorageController::class, ['X-StorageApi-Token' => '1-abc'], '1-abc', false];
    }

    /**
     * @param class-string $controller
     * @param array<string, string> $headers
     */
    #[DataProvider('provideReceivedCredentials')]
    public function testConnectionIsAskedAboutWhatTheClientSent(
        string $controller,
        array $headers,
        string $sent,
        bool $answered,
    ): void {
        self::$connection->setScenario(['detail' => $this->enforcedProject()]);
        $kernel = $this->kernel(true);
        $token = $this->authenticate($kernel, $controller, $headers);

        try {
            $this->checker($kernel)->checkPermissions($token, $this->updateVariable());
            self::assertTrue($answered);
        } catch (AuthzUnavailableException $e) {
            self::assertFalse($answered);
            self::assertSame(503, $e->getCode());
        }

        $checks = array_values(array_filter(
            self::$connection->getRequests(),
            static fn(array $request) => $request['path'] === self::CHECK,
        ));
        self::assertCount(1, $checks);
        self::assertSame('Bearer ' . $sent, $checks[0]['headers']['x-subject-token']);
        self::assertSame('Bearer own-service-jwt', $checks[0]['headers']['x-kubernetes-authorization']);
        self::assertSame(
            [
                'projectId' => 42,
                'clientIp' => '127.0.0.1',
                'checks' => [['action' => 'vault:variable:update', 'branchId' => 456]],
            ],
            json_decode($checks[0]['body'], true),
        );
    }

    public static function provideAssertionCredentials(): Generator
    {
        $pod = 'head.' . rtrim(strtr(base64_encode('{"sub":"system:serviceaccount:a:b"}'), '+/', '-_'), '=') . '.sig';

        yield 'a PAT exchanged for an assertion: the PAT' => [self::PAT, self::PAT];
        yield 'a pod: the assertion obtained for it' => [$pod, 'kbc_txn_'];
    }

    /**
     * @param non-empty-string $subjectPrefix
     */
    #[DataProvider('provideAssertionCredentials')]
    public function testSubjectUnderAnAssertion(string $sent, string $subjectPrefix): void
    {
        $kernel = $this->kernel(true, assertionEnabled: true);
        $token = $this->authenticate($kernel, StorageController::class, ['Authorization' => 'Bearer ' . $sent]);

        self::assertStringStartsWith('kbc_txn_', $token->getTokenValue());
        self::assertStringStartsWith($subjectPrefix, (string) $token->getAuthzSubject());
    }

    public function testSwitchedOffNobodyIsAsked(): void
    {
        self::$connection->setScenario(['detail' => $this->enforcedProject()]);
        $kernel = $this->kernel(false);
        $token = $this->authenticate($kernel, PassOnController::class, ['Authorization' => 'Bearer ' . self::PAT]);

        $this->expectException(PermissionDeniedException::class);
        try {
            $this->checker($kernel)->checkPermissions($token, $this->updateVariable());
        } finally {
            self::assertNotContains(self::CHECK, array_column(self::$connection->getRequests(), 'path'));
        }
    }

    public static function provideEnvironmentSwitches(): Generator
    {
        yield 'on' => ['%env(bool:AUTHZ_CHECK_TEST_SWITCH)%', 'true', 1];
        yield 'off' => ['%env(bool:AUTHZ_CHECK_TEST_SWITCH)%', 'false', 0];
        yield 'on, without a processor' => ['%env(AUTHZ_CHECK_TEST_SWITCH)%', '1', 1];
        yield 'empty' => ['%env(AUTHZ_CHECK_TEST_SWITCH)%', '', 0];
    }

    #[DataProvider('provideEnvironmentSwitches')]
    public function testSwitchMayComeFromTheEnvironment(string $setting, string $value, int $calls): void
    {
        $_ENV['AUTHZ_CHECK_TEST_SWITCH'] = $value;
        self::$connection->setScenario(['detail' => $this->enforcedProject(['role' => 'admin'])]);
        $kernel = $this->kernel($setting);
        $token = $this->authenticate($kernel, PassOnController::class, ['Authorization' => 'Bearer ' . self::PAT]);

        try {
            $this->checker($kernel)->checkPermissions($token, $this->updateVariable());
        } finally {
            unset($_ENV['AUTHZ_CHECK_TEST_SWITCH']);
        }

        self::assertCount($calls, array_keys(array_column(self::$connection->getRequests(), 'path'), self::CHECK));
    }

    public function testTokenOfAPodIsNeverSent(): void
    {
        $token = new StorageApiToken(
            ['owner' => ['id' => 42]],
            'head.' . rtrim(strtr(base64_encode('{"sub":"system:serviceaccount:a:b"}'), '+/', '-_'), '=') . '.sig',
            AuthType::BEARER,
        );

        self::assertNull($token->getAuthzSubject());
        $this->assertNoAnswer($token);
        self::assertSame([], self::$connection->getRequests());
    }

    public function testRequestWithoutAClientAddressGetsNoAnswer(): void
    {
        $this->assertNoAnswer($this->token(), requests: new RequestStack());
        self::assertSame([], self::$connection->getRequests());
        self::assertFalse($this->records[0]['context']['hasRequest']);
    }

    public function testRequestWithoutAnAddressGetsNoAnswer(): void
    {
        $requests = new RequestStack();
        $requests->push(new Request());

        $this->assertNoAnswer($this->token(), requests: $requests);
        self::assertSame([], self::$connection->getRequests());
        self::assertTrue($this->records[0]['context']['hasRequest']);
    }

    public function testBodyWithoutAnAddressIsNotAccepted(): void
    {
        $identity = new class implements RequestAuthenticatorInterface {
            public function __invoke(RequestInterface $request): RequestInterface
            {
                return $request;
            }
        };
        $renew = static fn() => throw new RuntimeException();
        $credential = new AssertionCredential('kbc_txn_held', 300, 42, $identity, $renew, 60, time(...));
        $token = new AssertionStorageApiToken(['owner' => ['id' => 42]], $credential, receivedAssertion: true);

        $this->assertNoAnswer($token);

        self::assertStringNotContainsString('clientIp', self::$connection->getRequests()[0]['body']);
        self::assertSame(400, $this->records[0]['context']['status']);
        self::assertSame('validation.failed', $this->records[0]['context']['code']);
    }

    public function testStorageTokenIsNotAcceptedAsTheSubject(): void
    {
        $this->assertNoAnswer($this->token());

        self::assertSame(400, $this->records[0]['context']['status']);
        self::assertSame('authz.subjectNotSupported', $this->records[0]['context']['code']);
    }

    public function testTokenOfAnotherKindGetsNoAnswer(): void
    {
        $this->assertNoAnswer(new BaseStorageApiToken(['owner' => ['id' => 42]], '1-abc', AuthType::STORAGE_TOKEN));
        self::assertSame([], self::$connection->getRequests());
    }

    public function testDecisionsAreRead(): void
    {
        self::$connection->setScenario(['authzAnswer' => ['catalogRevision' => 3, 'enforced' => true, 'results' => [
            ['action' => 'a', 'decision' => 'deny', 'deniedBy' => 'somethingNew'],
            ['action' => 'b', 'decision' => 'allow', 'branchId' => 456, 'componentId' => 'keboola.component'],
        ]]]);

        $decisions = $this->client()->check($this->token(), [new AuthzCheck('a'), new AuthzCheck('b')], false);

        self::assertSame(
            [['a', false, 'somethingNew', null, null], ['b', true, null, 456, 'keboola.component']],
            array_map(
                static fn($d) => [$d->action, $d->allowed, $d->deniedBy, $d->branchId, $d->componentId],
                $decisions,
            ),
        );
    }

    public function testAnswerForComparisonNeedNotBeEnforced(): void
    {
        self::$connection->setScenario(['authzAnswer' => [
            'enforced' => false,
            'results' => [['action' => 'a', 'decision' => 'allow']],
        ]]);

        self::assertCount(1, $this->client()->check($this->token(), [new AuthzCheck('a')], true));
        $this->assertNoAnswer($this->token());
    }

    public static function provideAnswersWhichAreNone(): Generator
    {
        $result = ['action' => 'a', 'decision' => 'allow'];
        yield 'nothing' => [200, []];
        yield 'too many results' => [200, ['enforced' => true, 'results' => [$result, $result]]];
        yield 'results not a list' => [200, ['enforced' => true, 'results' => ['x' => $result]]];
        yield 'unknown decision' => [200, ['enforced' => true, 'results' => [['action' => 'a', 'decision' => 'yes']]]];
        yield 'no action' => [200, ['enforced' => true, 'results' => [['decision' => 'allow']]]];
        yield 'a branch of another type' => [200, ['enforced' => true, 'results' => [$result + ['branchId' => []]]]];
        yield 'a component of another type' => [
            200,
            ['enforced' => true, 'results' => [$result + ['componentId' => 1]]],
        ];
        yield 'unknown action' => [400, ['code' => 'authz.unknownAction']];
        yield 'another 401' => [401, ['code' => 'something.else']];
        yield 'caller not allowed' => [403, ['code' => 'authz.callerNotAllowed']];
        yield 'failure' => [500, ['code' => 'authz.notConfigured']];
    }

    /**
     * @param array<mixed> $answer
     */
    #[DataProvider('provideAnswersWhichAreNone')]
    public function testEverythingElseIsNoAnswer(int $status, array $answer): void
    {
        self::$connection->setScenario(['authzStatus' => $status, 'authzAnswer' => $answer]);

        $this->assertNoAnswer($this->token());

        self::assertCount(1, self::$connection->getRequests());
        foreach ($this->records as $record) {
            self::assertStringNotContainsString('1-abc', (string) json_encode($record));
        }
    }

    public function testInvalidCredentialOfTheUser(): void
    {
        self::$connection->setScenario(['authzStatus' => 401, 'authzAnswer' => ['code' => 'authz.subjectInvalid']]);

        $this->expectException(AuthzSubjectInvalidException::class);
        $this->client()->check($this->token(), [new AuthzCheck('a')], false);
    }

    public static function provideAttempts(): Generator
    {
        yield 'a decision is tried twice' => [false, 2];
        yield 'a comparison once' => [true, 1];
    }

    #[DataProvider('provideAttempts')]
    public function testUnavailableConnection(bool $compareOnly, int $attempts): void
    {
        self::$connection->setScenario(['authzStatus' => 503, 'authzAnswer' => ['code' => 'x']]);

        try {
            $this->client()->check($this->token(), [new AuthzCheck('a')], $compareOnly);
            self::fail('There is no answer');
        } catch (AuthzUnavailableException $e) {
            self::assertNull($e->getPrevious());
        }
        self::assertCount($attempts, self::$connection->getRequests());
    }

    public function testDecisionIsTriedAgainAfterATransportFailure(): void
    {
        self::$connection->setScenario(['authzDelayMs' => 600]);
        $identity = new class implements RequestAuthenticatorInterface {
            public int $calls = 0;

            public function __invoke(RequestInterface $request): RequestInterface
            {
                ++$this->calls;

                return $request;
            }
        };
        $requests = new RequestStack();
        $requests->push(new Request(server: ['REMOTE_ADDR' => '203.0.113.7']));
        $url = self::$connection->url;
        $client = new HttpAuthzCheckClient($url, $identity, $requests, 'test', 0.2, 0.2, new NullLogger());

        try {
            $client->check($this->token(), [new AuthzCheck('a')], false);
            self::fail('There is no answer');
        } catch (AuthzUnavailableException $e) {
            self::assertNull($e->getPrevious());
        }

        // one call of the identity for each attempt
        self::assertSame(2, $identity->calls);
        // the fake serves one request at a time, so the next test would wait for these
        usleep(1_200_000);
    }

    public function testComparisonDoesNotWaitForASlowConnection(): void
    {
        self::$connection->setScenario(['authzDelayMs' => 1500]);
        $startedAt = microtime(true);

        try {
            $this->client()->check($this->token(), [new AuthzCheck('a')], true);
            self::fail('There is no answer');
        } catch (AuthzUnavailableException $e) {
            self::assertNull($e->getPrevious());
        }

        self::assertLessThan(1.0, microtime(true) - $startedAt);
        // the fake serves one request at a time, so the next test would wait for this one
        usleep(1_500_000);
    }

    public function testRedirectIsNotFollowed(): void
    {
        self::$connection->setScenario(['authzStatus' => 302, 'redirectTo' => '/elsewhere']);

        $this->assertNoAnswer($this->token());

        self::assertSame([self::CHECK], array_column(self::$connection->getRequests(), 'path'));
    }

    public static function provideOwnRegistrations(): Generator
    {
        yield 'autowired under its class' => [static function (ContainerBuilder $container): void {
            $container->register(PermissionChecker::class)->setAutowired(true)->setAutoconfigured(true);
        }];
        yield 'under another name' => [static function (ContainerBuilder $container): void {
            $container->register('app.checker', PermissionChecker::class)->setPublic(true);
            $container->setAlias(PermissionChecker::class, 'app.checker')->setPublic(true);
        }];
        yield 'a subclass without a constructor' => [static function (ContainerBuilder $container): void {
            $container->register(PermissionChecker::class, OwnPermissionChecker::class)->setAutowired(true);
        }];
    }

    /**
     * @param Closure(ContainerBuilder): void $services
     */
    #[DataProvider('provideOwnRegistrations')]
    public function testCheckerOfTheServiceAsksToo(Closure $services): void
    {
        self::$connection->setScenario(['detail' => $this->enforcedProject()]);
        $kernel = $this->kernel(true, services: $services);
        $token = $this->authenticate($kernel, PassOnController::class, ['Authorization' => 'Bearer ' . self::PAT]);

        $this->checker($kernel)->checkPermissions($token, $this->updateVariable());

        self::assertContains(self::CHECK, array_column(self::$connection->getRequests(), 'path'));
    }

    public static function provideLoggerRegistrations(): Generator
    {
        yield 'none given' => [static function (ContainerBuilder $container): void {
            $container->register(PermissionChecker::class);
        }];
        yield 'set by its name' => [static function (ContainerBuilder $container): void {
            $container->register(PermissionChecker::class)->setArgument('$logger', new Reference('logger'));
        }];
    }

    /**
     * @param Closure(ContainerBuilder): void $services
     */
    #[DataProvider('provideLoggerRegistrations')]
    public function testCheckerHasTheClientAndALogger(Closure $services): void
    {
        self::$connection->setScenario(['detail' => $this->enforcedProject()]);
        $kernel = $this->kernel(true, services: $services);
        $token = $this->authenticate($kernel, PassOnController::class, ['Authorization' => 'Bearer ' . self::PAT]);
        $checker = $this->checker($kernel);

        $checker->checkPermissions($token, $this->updateVariable());

        self::assertContains(self::CHECK, array_column(self::$connection->getRequests(), 'path'));
        $logger = (new ReflectionProperty(PermissionChecker::class, 'logger'))->getValue($checker);
        self::assertNotInstanceOf(NullLogger::class, $logger);
    }

    public static function provideCheckersWithoutAPlaceForTheClient(): Generator
    {
        yield 'own constructor' => [static function (ContainerBuilder $container): void {
            $container->register(PermissionChecker::class, CheckerWithOwnConstructor::class);
        }];
        yield 'a synthetic one next to the usual one' => [static function (ContainerBuilder $container): void {
            $container->register('app.checker', PermissionChecker::class)->setSynthetic(true)->setPublic(true);
        }];
        yield 'own factory' => [static function (ContainerBuilder $container): void {
            $container->register(PermissionChecker::class)
                ->setFactory([OwnPermissionChecker::class, 'create']);
        }];
        yield 'own client' => [static function (ContainerBuilder $container): void {
            $container->register('app.client', OwnAuthzClient::class);
            $container->register(PermissionChecker::class)->setArgument('$authzClient', new Reference('app.client'));
        }];
        yield 'synthetic' => [static function (ContainerBuilder $container): void {
            $container->register(PermissionChecker::class)->setSynthetic(true);
        }];
        yield 'another one next to the usual one' => [static function (ContainerBuilder $container): void {
            $container->register('app.checker', PermissionChecker::class)
                ->setFactory([OwnPermissionChecker::class, 'create']);
        }];
        yield 'none at all' => [static function (ContainerBuilder $container): void {
            $container->register(PermissionChecker::class, stdClass::class);
        }];
    }

    /**
     * @param Closure(ContainerBuilder): void $services
     */
    #[DataProvider('provideCheckersWithoutAPlaceForTheClient')]
    public function testSwitchWithoutEffectStopsTheBuild(Closure $services): void
    {
        $this->expectException(LogicException::class);
        $this->expectExceptionMessage('keboola_api.authz_check_enabled is set, but the check would have no effect.');

        $this->kernel(true, services: $services);
    }

    public function testReceivedAssertionIsAskedWithoutAnAddressAndGetsNoAnswer(): void
    {
        self::$connection->setScenario(['detail' => $this->enforcedProject()]);
        $kernel = $this->kernel(true, assertionEnabled: true);
        $claims = ['exp' => time() + 300, 'scope' => 'jobQueue'];
        $payload = rtrim(strtr(base64_encode((string) json_encode($claims)), '+/', '-_'), '=');
        $assertion = 'kbc_txn_head.' . $payload . '.signature';
        $token = $this->authenticate($kernel, StorageController::class, [
            'Authorization' => 'Bearer ' . $assertion,
            'X-Kubernetes-Authorization' => 'Bearer caller-jwt',
        ]);

        try {
            $this->checker($kernel)->checkPermissions($token, $this->updateVariable());
            self::fail('The endpoint requires the address of the user');
        } catch (AuthzUnavailableException $e) {
            self::assertSame(503, $e->getCode());
        }

        $checks = array_values(array_filter(
            self::$connection->getRequests(),
            static fn(array $request) => $request['path'] === self::CHECK,
        ));
        self::assertCount(1, $checks);
        self::assertSame('Bearer ' . $assertion, $checks[0]['headers']['x-subject-token']);
        self::assertSame(
            ['projectId' => 42, 'checks' => [['action' => 'vault:variable:update', 'branchId' => 456]]],
            json_decode($checks[0]['body'], true),
        );
    }

    public function testComparisonsOfARequestShareTheirTime(): void
    {
        self::$connection->setScenario([
            'authzDelayMs' => 300,
            'authzAnswer' => ['results' => [['action' => 'a', 'decision' => 'allow']]],
        ]);
        $requests = new RequestStack();
        $requests->push(new Request(server: ['REMOTE_ADDR' => '203.0.113.7']));
        $client = $this->client($requests, 0.5);
        $compare = function () use ($client): string {
            try {
                $client->check($this->token(), [new AuthzCheck('a')], true);
                return 'answered';
            } catch (AuthzComparisonSkippedException) {
                return 'skipped';
            } catch (AuthzUnavailableException) {
                return 'no answer';
            }
        };

        $startedAt = microtime(true);
        $outcomes = [$compare(), $compare(), $compare(), $compare()];

        self::assertSame(['answered', 'no answer', 'skipped', 'skipped'], $outcomes);
        self::assertLessThan(1.0, microtime(true) - $startedAt);
        self::assertCount(2, self::$connection->getRequests());
        self::assertSame(
            [
                'Authorization check call failed.',
                'No time is left to compare authorization checks of this request.',
            ],
            array_column($this->records, 'message'),
        );

        // the fake serves one request at a time
        usleep(300_000);
        $requests->pop();
        $requests->push(new Request(server: ['REMOTE_ADDR' => '203.0.113.7']));
        self::assertSame('answered', $compare());
    }

    public function testNoTimeForComparisonsMeansNoCall(): void
    {
        try {
            $this->client(compareTimeout: 0.0)->check($this->token(), [new AuthzCheck('a')], true);
            self::fail('There is no answer');
        } catch (AuthzComparisonSkippedException) {
        }

        self::assertSame([], self::$connection->getRequests());
    }

    public function testComparisonDoesNotRenewTheAssertion(): void
    {
        $renewals = 0;
        $token = $this->tokenWithAnEndingAssertion(function () use (&$renewals): never {
            ++$renewals;
            throw new HttpException(403, 'The identity of the pod has ended.');
        });

        try {
            $this->client()->check($token, [new AuthzCheck('a')], true);
            self::fail('The endpoint does not take an assertion');
        } catch (AuthzUnavailableException) {
        }

        self::assertSame(0, $renewals);
        $checks = self::$connection->getRequests();
        self::assertSame('Bearer kbc_txn_held', $checks[0]['headers']['x-subject-token']);
    }

    public static function provideFailedRenewals(): Generator
    {
        yield 'credential not valid' => [new HttpException(401, 'x'), AuthzSubjectInvalidException::class];
        yield 'refused' => [new HttpException(403, 'x'), AuthzUnavailableException::class];
        yield 'unavailable' => [new HttpException(503, 'x'), AuthzUnavailableException::class];
        yield 'anything else' => [new RuntimeException('x'), AuthzUnavailableException::class];
    }

    /**
     * @param class-string<Throwable> $expected
     */
    #[DataProvider('provideFailedRenewals')]
    public function testFailedRenewalIsNoDecision(Throwable $failure, string $expected): void
    {
        $token = $this->tokenWithAnEndingAssertion(static fn() => throw $failure);

        try {
            $this->client()->check($token, [new AuthzCheck('a')], false);
            self::fail('There is no decision');
        } catch (AuthzUnavailableException|AuthzSubjectInvalidException $e) {
            self::assertSame($expected, $e::class);
            self::assertNull($e->getPrevious());
        }
        self::assertSame([], self::$connection->getRequests());
    }

    public static function provideRefusalCodes(): Generator
    {
        yield 'a code' => ['authz.unknownAction', 'authz.unknownAction'];
        yield 'something else' => ['Bearer 1-abc', null];
    }

    #[DataProvider('provideRefusalCodes')]
    public function testOnlyACodeOfTheAnswerIsLogged(string $code, ?string $logged): void
    {
        self::$connection->setScenario(['authzStatus' => 400, 'authzAnswer' => ['code' => $code]]);

        $this->assertNoAnswer($this->token());

        self::assertSame($logged, $this->records[0]['context']['code']);
    }

    /**
     * @param Closure(): never $renew
     */
    private function tokenWithAnEndingAssertion(Closure $renew): AssertionStorageApiToken
    {
        $now = 1000;
        $identity = new class implements RequestAuthenticatorInterface {
            public function __invoke(RequestInterface $request): RequestInterface
            {
                return $request;
            }
        };
        $credential = new AssertionCredential('kbc_txn_held', 300, 42, $identity, $renew, 60, static function () use (
            &$now,
        ): int {
            return $now;
        });
        $now += 280;

        return new AssertionStorageApiToken(['owner' => ['id' => 42]], $credential);
    }

    private function assertNoAnswer(BaseStorageApiToken $token, ?RequestStack $requests = null): void
    {
        try {
            $this->client($requests)->check($token, [new AuthzCheck('a')], false);
            self::fail('There is no answer');
        } catch (AuthzUnavailableException $e) {
            self::assertNull($e->getPrevious());
        }
    }

    private function token(): StorageApiToken
    {
        return new StorageApiToken(['owner' => ['id' => 42]], '1-abc', AuthType::STORAGE_TOKEN);
    }

    private function client(?RequestStack $requests = null, float $compareTimeout = 0.3): HttpAuthzCheckClient
    {
        if ($requests === null) {
            $requests = new RequestStack();
            $requests->push(new Request(server: ['REMOTE_ADDR' => '203.0.113.7']));
        }
        $identity = new class implements RequestAuthenticatorInterface {
            public function __invoke(RequestInterface $request): RequestInterface
            {
                return $request->withHeader('X-Kubernetes-Authorization', 'Bearer own-service-jwt');
            }
        };
        $record = function (string $message, array $context): void {
            $this->records[] = ['message' => $message, 'context' => $context];
        };
        $logger = new class ($record) extends AbstractLogger {
            public function __construct(private readonly Closure $record)
            {
            }

            public function log($level, string|Stringable $message, array $context = []): void
            {
                ($this->record)((string) $message, $context);
            }
        };

        $url = self::$connection->url;

        return new HttpAuthzCheckClient($url, $identity, $requests, 'test', 5.0, $compareTimeout, $logger);
    }

    private function kernel(
        bool|int|string|null $authzCheckEnabled,
        bool $assertionEnabled = false,
        ?Closure $services = null,
    ): AssertionTestingKernel {
        $kernel = new AuthzTestingKernel(
            self::$connection->url,
            self::$workDir . '/sa-token',
            $assertionEnabled,
            // a kernel with services of its own must not reuse a container built without them
            self::$workDir . '/cache-' . ($services === null
                ? md5(serialize([$authzCheckEnabled, $assertionEnabled]))
                : uniqid()),
            $authzCheckEnabled,
            $services,
        );
        $kernel->boot();

        return $this->kernels[] = $kernel;
    }

    /**
     * @param class-string $controller
     * @param array<string, string> $headers
     */
    private function authenticate(
        AssertionTestingKernel $kernel,
        string $controller,
        array $headers,
    ): StorageApiToken {
        $request = new Request(server: ['REMOTE_ADDR' => '127.0.0.1']);
        $request->attributes->set('_controller', new $controller());
        $request->headers->add($headers + ['X-KBC-ProjectId' => '42']);
        $requestStack = $kernel->getContainer()->get('request_stack');
        assert($requestStack instanceof RequestStack);
        $requestStack->push($request);

        $authenticator = $kernel->getContainer()->get(AssertionTestingKernel::AUTHENTICATOR_ID);
        assert($authenticator instanceof AttributeAuthenticator);
        $token = $authenticator->authenticate($request)->getUser();
        self::assertInstanceOf(StorageApiToken::class, $token);

        return $token;
    }

    private function checker(AssertionTestingKernel $kernel): PermissionChecker
    {
        $checker = $kernel->getContainer()->get(PermissionChecker::class);
        assert($checker instanceof PermissionChecker);

        return $checker;
    }

    /**
     * @param array<string, mixed> $admin
     * @return array<string, mixed>
     */
    private function enforcedProject(array $admin = []): array
    {
        $detail = ['owner' => ['id' => 42, 'name' => 'project', 'features' => ['authz-compatible']]];
        if ($admin === []) {
            // A person with custom roles only, whom the rule of the check refuses.
            return $detail + ['admin' => null, 'isCustomRoleToken' => true];
        }

        return $detail + ['admin' => ['id' => 7] + $admin];
    }

    private function updateVariable(): CanModifyVariable
    {
        return new CanModifyVariable(BranchType::DEV, VariableOperation::UPDATE, 456);
    }
}
