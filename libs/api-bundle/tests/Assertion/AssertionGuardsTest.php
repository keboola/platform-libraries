<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Tests\Assertion;

use Closure;
use Generator;
use GuzzleHttp\Exception\ConnectException;
use GuzzleHttp\Psr7\Request as OutgoingRequest;
use Keboola\ApiBundle\Exception\StorageMaintenanceAuthenticationException;
use Keboola\ApiBundle\Security\StorageApiToken\Assertion\AssertionCredential;
use Keboola\ApiBundle\Security\StorageApiToken\Assertion\AssertionExchangeException;
use Keboola\ApiBundle\Security\StorageApiToken\Assertion\AssertionStorageClientOptions;
use Keboola\ApiBundle\Security\StorageApiToken\Assertion\ExchangedAssertion;
use Keboola\ApiBundle\Security\StorageApiToken\Assertion\HttpAssertionExchanger;
use Keboola\ApiBundle\Security\StorageApiToken\Assertion\RefusedAuthentication;
use Keboola\ApiClientBase\Auth\RequestAuthenticatorInterface;
use Keboola\StorageApiBranch\Factory\AuthType;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Psr\Http\Message\RequestInterface;
use Psr\Log\AbstractLogger;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;
use RuntimeException;
use Stringable;

/**
 * The guards which an end-to-end request cannot tell apart, each tested where it stands.
 */
class AssertionGuardsTest extends TestCase
{
    private static FakeConnection $connection;

    public static function setUpBeforeClass(): void
    {
        self::$connection = new FakeConnection();
    }

    public static function tearDownAfterClass(): void
    {
        self::$connection->stop();
    }

    protected function setUp(): void
    {
        self::$connection->setScenario([]);
    }

    public function testExchangeDoesNotFollowARedirect(): void
    {
        $other = new FakeConnection();
        try {
            self::$connection->setScenario([
                'exchangeFailsAfter' => 0,
                'exchangeStatus' => 302,
                'redirectTo' => $other->url . '/target',
            ]);

            try {
                $this->createExchanger(self::$connection->url)->exchange(42, 'kbc_pat_secret', 'vault', null);
                self::fail('A redirect is not an assertion.');
            } catch (AssertionExchangeException $e) {
                self::assertSame(302, $e->status);
            }

            self::assertSame([], $other->getRequests());
        } finally {
            $other->stop();
        }
    }

    public static function provideAnswersForAnotherProject(): Generator
    {
        yield 'another project than requested' => ['scenario' => ['projectId' => 43]];
        yield 'token detail of another project' => ['scenario' => ['detail' => ['owner' => ['id' => 43]]]];
    }

    /**
     * @param array<string, mixed> $scenario
     */
    #[DataProvider('provideAnswersForAnotherProject')]
    public function testExchangeAnsweringForAnotherProjectIsRefused(array $scenario): void
    {
        self::$connection->setScenario($scenario);

        $this->expectException(AssertionExchangeException::class);
        $this->expectExceptionMessage('unusable response');

        $this->createExchanger(self::$connection->url)->exchange(42, 'kbc_pat_secret', 'vault', null);
    }

    public static function provideLoggedRefusals(): Generator
    {
        yield 'bad request' => ['status' => 400, 'level' => 'info'];
        yield 'invalid credential' => ['status' => 401, 'level' => 'info'];
        yield 'forbidden' => ['status' => 403, 'level' => 'info'];
        yield 'not found' => ['status' => 404, 'level' => 'warning'];
        yield 'rate limited' => ['status' => 429, 'level' => 'warning'];
    }

    #[DataProvider('provideLoggedRefusals')]
    public function testRefusedExchangeIsLoggedWithItsStatusOnly(int $status, string $level): void
    {
        self::$connection->setScenario(['exchangeFailsAfter' => 0, 'exchangeStatus' => $status]);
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

        try {
            $this->createExchanger(self::$connection->url, $logger)->exchange(42, 'kbc_pat_secret', 'vault', null);
            self::fail('The exchange is refused.');
        } catch (AssertionExchangeException) {
        }

        self::assertSame([[$level, 'Assertion exchange was refused.', ['status' => $status]]], $logger->records);
    }

    public function testExchangeEndsAtItsDeadline(): void
    {
        // A server of its own: it is still busy with the delayed answer when the test ends.
        $slow = new FakeConnection();
        $slow->setScenario(['exchangeDelay' => 3]);
        $exchanger = new HttpAssertionExchanger(
            $slow->url,
            $this->createServiceIdentity(),
            'test',
            3,
            30,
            1,
            new NullLogger(),
        );
        $startedAt = microtime(true);

        try {
            $exchanger->exchange(42, 'kbc_pat_secret', 'vault', null);
            self::fail('Connection does not answer in time.');
        } catch (AssertionExchangeException) {
        }

        // The attempt is cut at the deadline, not at its own timeout of 30 seconds, and nothing follows it.
        self::assertLessThan(2.5, microtime(true) - $startedAt);
        self::assertCount(1, $slow->getRequests());
        $slow->stop();
    }

    public function testNoRetryIsStartedPastTheDeadline(): void
    {
        self::$connection->setScenario(['exchangeFailsAfter' => 0, 'exchangeStatus' => 500]);
        $exchanger = new HttpAssertionExchanger(
            self::$connection->url,
            $this->createServiceIdentity(),
            'test',
            3,
            30,
            2,
            new NullLogger(),
        );

        try {
            $exchanger->exchange(42, 'kbc_pat_secret', 'vault', null);
            self::fail('The exchange fails.');
        } catch (AssertionExchangeException $e) {
            self::assertSame(500, $e->status);
        }

        // One retry after a second; the next wait of two seconds would end after the deadline.
        self::assertCount(2, self::$connection->getRequests());
    }

    public function testFailedCallLeavesNoRequestInTheException(): void
    {
        $socket = stream_socket_server('tcp://127.0.0.1:0');
        assert($socket !== false);
        $closedUrl = 'http://' . stream_socket_get_name($socket, false);
        fclose($socket);

        try {
            $this->createExchanger($closedUrl)->exchange(42, 'kbc_pat_secret', 'vault', null);
            self::fail('Nothing listens there.');
        } catch (AssertionExchangeException $e) {
            self::assertNull($e->getPrevious());
            self::assertStringContainsString(ConnectException::class, $e->getMessage());
            self::assertStringNotContainsString('kbc_pat_secret', $e->getMessage());
        }
    }

    public function testRenewalForAnotherProjectIsRefused(): void
    {
        $now = 1000;
        $credential = $this->createCredential(
            static fn(): ExchangedAssertion => new ExchangedAssertion('kbc_txn_other', 300, 43, []),
            static function () use (&$now): int {
                return $now;
            },
        );
        $now += 300;

        for ($i = 0; $i < 2; $i++) {
            try {
                $credential->current();
                self::fail('The assertion of another project must not be used.');
            } catch (RuntimeException $e) {
                self::assertSame('The renewed assertion is for another project.', $e->getMessage());
            }
        }
        self::assertSame('kbc_txn_first', $credential->held());
    }

    public static function provideOutgoingUrls(): Generator
    {
        yield 'Storage' => ['url' => 'https://connection.test/v2/storage/jobs', 'applied' => true];
        yield 'another scheme' => ['url' => 'http://connection.test/v2/storage/jobs', 'applied' => false];
        yield 'another host' => ['url' => 'https://elsewhere.test/v2/storage/jobs', 'applied' => false];
        yield 'another port' => ['url' => 'https://connection.test:8443/v2/storage/jobs', 'applied' => false];
    }

    #[DataProvider('provideOutgoingUrls')]
    public function testCredentialsAreAddedForTheStorageOriginOnly(string $url, bool $applied): void
    {
        $options = new AssertionStorageClientOptions(
            $this->createCredential(
                static fn(): ExchangedAssertion => throw new RuntimeException('No renewal expected.'),
                static fn(): int => 1000,
            ),
        );
        $options->setUrl('https://connection.test');
        $options->setToken('kbc_txn_first');
        $options->setAuthType(AuthType::BEARER);

        $sent = null;
        $middlewares = $options->getClientConstructOptions()['middlewares'];
        assert(is_array($middlewares) && is_callable($middlewares[0]));
        $handler = $middlewares[0](static function (RequestInterface $request) use (&$sent): void {
            $sent = $request;
        });
        assert(is_callable($handler));
        // A request which still carries the assertion, so only its origin decides.
        $handler(new OutgoingRequest('GET', $url, ['Authorization' => 'Bearer kbc_txn_first']), []);

        self::assertInstanceOf(RequestInterface::class, $sent);
        self::assertSame($applied ? 'Bearer own-service-jwt' : '', $sent->getHeaderLine('X-Kubernetes-Authorization'));
    }

    public function testRebuiltMaintenanceRefusalKeepsItsData(): void
    {
        $original = new StorageMaintenanceAuthenticationException('Down.', new RuntimeException('upstream'), 30);

        $rebuilt = RefusedAuthentication::of($original)->toException();

        self::assertInstanceOf(StorageMaintenanceAuthenticationException::class, $rebuilt);
        self::assertSame('Down.', $rebuilt->getMessageKey());
        self::assertSame(503, $rebuilt->getCode());
        self::assertSame(30, $rebuilt->getRetryAfter());
        self::assertSame($original->getContext(), $rebuilt->getContext());
        self::assertNull($rebuilt->getPrevious());
    }

    private function createExchanger(string $url, LoggerInterface $logger = new NullLogger()): HttpAssertionExchanger
    {
        return new HttpAssertionExchanger($url, $this->createServiceIdentity(), 'test', 0, 5, 45, $logger);
    }

    private function createServiceIdentity(): RequestAuthenticatorInterface
    {
        return new class implements RequestAuthenticatorInterface {
            public function __invoke(RequestInterface $request): RequestInterface
            {
                return $request->withHeader('X-Kubernetes-Authorization', 'Bearer own-service-jwt');
            }
        };
    }

    /**
     * @param Closure(non-empty-string): ExchangedAssertion $renew
     * @param Closure(): int $clock
     */
    private function createCredential(Closure $renew, Closure $clock): AssertionCredential
    {
        return new AssertionCredential(
            'kbc_txn_first',
            300,
            42,
            $this->createServiceIdentity(),
            $renew,
            60,
            $clock,
        );
    }
}
