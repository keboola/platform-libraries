<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Tests\Assertion;

use Closure;
use Generator;
use Keboola\ApiBundle\Security\AttributeAuthenticator;
use Keboola\ApiBundle\Security\Authz\HttpAuthzCheckClient;
use Keboola\ApiBundle\Security\StorageApiToken\StorageApiToken;
use Keboola\ApiClientBase\Auth\RequestAuthenticatorInterface;
use Keboola\PermissionChecker\Authz\AuthzCheck;
use Keboola\PermissionChecker\Authz\VariableOperation;
use Keboola\PermissionChecker\BranchType;
use Keboola\PermissionChecker\Check\Vault\CanModifyVariable;
use Keboola\PermissionChecker\Exception\AuthzSubjectInvalidException;
use Keboola\PermissionChecker\Exception\AuthzUnavailableException;
use Keboola\PermissionChecker\Exception\PermissionDeniedException;
use Keboola\PermissionChecker\PermissionChecker;
use Keboola\StorageApiBranch\Factory\AuthType;
use Keboola\StorageApiBranch\StorageApiToken as BaseStorageApiToken;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Psr\Http\Message\RequestInterface;
use Psr\Log\AbstractLogger;
use Psr\Log\NullLogger;
use Stringable;
use Symfony\Component\HttpFoundation\Request;
use Symfony\Component\HttpFoundation\RequestStack;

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

    public static function provideReceivedCredentials(): Generator
    {
        yield 'a PAT passed on' => [PassOnController::class, ['Authorization' => 'Bearer ' . self::PAT], self::PAT];
        yield 'a PAT exchanged for a Storage token' => [
            StorageController::class,
            ['Authorization' => 'Bearer ' . self::PAT],
            self::PAT,
        ];
        yield 'a Storage token' => [StorageController::class, ['X-StorageApi-Token' => '1-abc'], '1-abc'];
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
    ): void {
        self::$connection->setScenario(['detail' => $this->enforcedProject()]);
        $kernel = $this->kernel(true);
        $token = $this->authenticate($kernel, $controller, $headers);

        $this->checker($kernel)->checkPermissions($token, $this->updateVariable());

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
        yield 'on' => ['true', 1];
        yield 'off' => ['false', 0];
    }

    #[DataProvider('provideEnvironmentSwitches')]
    public function testSwitchMayComeFromTheEnvironment(string $value, int $calls): void
    {
        $_ENV['AUTHZ_CHECK_TEST_SWITCH'] = $value;
        self::$connection->setScenario(['detail' => $this->enforcedProject(['role' => 'admin'])]);
        $kernel = $this->kernel('%env(bool:AUTHZ_CHECK_TEST_SWITCH)%');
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
            ['action' => 'b', 'decision' => 'allow'],
        ]]]);

        $decisions = $this->client()->check($this->token(), [new AuthzCheck('a'), new AuthzCheck('b')], false);

        self::assertSame(
            [['a', false, 'somethingNew'], ['b', true, null]],
            array_map(static fn($d) => [$d->action, $d->allowed, $d->deniedBy], $decisions),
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

    private function client(?RequestStack $requests = null): HttpAuthzCheckClient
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

        return new HttpAuthzCheckClient(self::$connection->url, $identity, $requests, 'test', 5.0, 0.3, $logger);
    }

    private function kernel(
        bool|string $authzCheckEnabled,
        bool $assertionEnabled = false,
    ): AssertionTestingKernel {
        $kernel = new AuthzTestingKernel(
            self::$connection->url,
            self::$workDir . '/sa-token',
            $assertionEnabled,
            self::$workDir . '/cache-' . md5(serialize([$authzCheckEnabled, $assertionEnabled])),
            $authzCheckEnabled,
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
