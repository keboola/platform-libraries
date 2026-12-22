<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Tracing;

use Keboola\OpenTelemetryBundle\Tests\Support\PhpProcess;
use Keboola\OpenTelemetryBundle\Tests\Support\Routing\RoutingTestController;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Symfony\Component\Filesystem\Filesystem;

/**
 * The server span of a request in an application of FrameworkBundle. The application runs in a process of its own: the
 * kernel of FrameworkBundle loads classes of the lowest versions, which report deprecations of PHP.
 */
class RoutePathProcessTest extends TestCase
{
    private string $directory;

    protected function setUp(): void
    {
        parent::setUp();

        $this->directory = sys_get_temp_dir() . '/' . uniqid('otel-bundle-routes-', true);
        (new Filesystem())->mkdir($this->directory);
    }

    protected function tearDown(): void
    {
        (new Filesystem())->remove($this->directory);

        parent::tearDown();
    }

    /**
     * @return iterable<string, array{string, string, string, string|null}>
     */
    public static function requestProvider(): iterable
    {
        yield 'placeholder' => ['GET', '/apps/123', 'GET /apps/{appId}', '/apps/{appId}'];
        yield 'trailing slash' => ['GET', '/repos/abc/', 'GET /repos/{name}/', '/repos/{name}/'];
        yield 'inline requirement' => ['GET', '/items/42', 'GET /items/{id}', '/items/{id}'];
        yield 'optional part left out' => ['GET', '/blog', 'GET /blog/{page}', '/blog/{page}'];
        yield 'important optional part' => ['GET', '/pages/2', 'GET /pages/{page}', '/pages/{page}'];
        yield 'optional part given' => ['GET', '/blog/7', 'GET /blog/{page}', '/blog/{page}'];
        yield 'container parameter in the path' => ['GET', '/api/things', 'GET /api/things', '/api/things'];
        yield 'localized route, en' => ['GET', '/en/article/7', 'GET /en/article/{id}', '/en/article/{id}'];
        yield 'localized route, cs' => ['GET', '/cs/clanek/7', 'GET /cs/clanek/{id}', '/cs/clanek/{id}'];
        yield 'second path of a list' => ['GET', '/documents/7', 'GET /documents/{id}', '/documents/{id}'];
        yield 'first path of a list in an attribute' => ['GET', '/first/7', 'GET /first/{id}', '/first/{id}'];
        yield 'second path of a list in an attribute' => ['GET', '/second/7', 'GET /second/{id}', '/second/{id}'];
        yield 'locale without a route of its own' => ['GET', '/de/help', 'GET /{_locale}/help', '/{_locale}/help'];
        yield 'a route and another one named like its locale' =>
            ['GET', '/en/news', 'GET /{_locale}/news', '/{_locale}/news'];
        yield 'the route with that name' => ['GET', '/english-news', 'GET /english-news', '/english-news'];
        yield 'unknown URL' => ['GET', '/nothing/here/123', 'GET', null];
        yield 'method not allowed' => ['POST', '/apps/123', 'POST', null];
        yield 'controller that throws' => ['GET', '/failures/9', 'GET /failures/{id}', '/failures/{id}'];
    }

    #[DataProvider('requestProvider')]
    public function testNamesTheServerSpanByThePathOfTheRoute(
        string $method,
        string $url,
        string $name,
        ?string $route,
    ): void {
        $result = $this->serve($url, ['TEST_METHOD' => $method]);

        self::assertSame($name, $result['name']);
        self::assertSame($route, $result['route']);
    }

    public function testEveryOtherTerminateListenerSeesTheNameOfTheRoute(): void
    {
        $result = $this->serve('/apps/123');

        self::assertSame('app_show', $result['seen'] ?? null);
        self::assertSame('GET /apps/{appId}', $result['name']);
    }

    public function testASubRequestKeepsItsNameAndTheServerSpanGetsThePath(): void
    {
        $result = $this->serve('/parents/1');

        self::assertSame('GET /parents/{id}', $result['name']);
        self::assertContains('GET ' . RoutingTestController::class . '::show', $result['spans']);
    }

    public function testKeepsARouteNameThatTheRouterDoesNotKnow(): void
    {
        $result = $this->serve('/anything', ['TEST_ROUTE' => 'set_by_hand']);

        self::assertSame('GET set_by_hand', $result['name']);
    }

    /**
     * @return iterable<string, array{int}>
     */
    public static function applicationListenerProvider(): iterable
    {
        // the order of two listeners with the same priority is the order of their registration
        yield 'before the listener of the package' => [PHP_INT_MIN + 1];
        yield 'after the listener of the package' => [PHP_INT_MIN];
    }

    #[DataProvider('applicationListenerProvider')]
    public function testAPathThatTheApplicationSetsItselfStays(int $priority): void
    {
        $result = $this->serve('/apps/123', ['TEST_LEGACY_PRIORITY' => (string) $priority]);

        self::assertSame('GET /legacy/{id}', $result['name']);
        self::assertSame('/legacy/{id}', $result['route']);
    }

    public function testKeepsTheNameOfTheMethodWhenTheExceptionLeavesTheKernel(): void
    {
        $result = $this->serve('/failures/9', ['TEST_CATCH' => '0']);

        self::assertArrayHasKey('thrown', $result);
        self::assertSame('GET', $result['name']);
    }

    public function testWritesThePathsWhenTheContainerIsBuilt(): void
    {
        $result = $this->serve('/apps/123');

        // read before the request
        self::assertSame('/apps/{appId}', $result['paths']['app_show'][''] ?? null);
    }

    public function testNamesTheSpanWithoutDebugToo(): void
    {
        $result = $this->serve('/apps/123', ['TEST_DEBUG' => '0']);

        self::assertSame('GET /apps/{appId}', $result['name']);
    }

    /**
     * @param array<string, string> $environment
     * @return array{
     *     name: string,
     *     route: string|null,
     *     spans: list<string>,
     *     seen?: string,
     *     paths: array<array<string>>|null,
     *     thrown?: string,
     * }
     */
    private function serve(string $url, array $environment = []): array
    {
        $process = PhpProcess::run(
            'route-span',
            $environment + [
                'TEST_DIRECTORY' => $this->directory,
                'TEST_URL' => $url,
                'TEST_METHOD' => 'GET',
                'TEST_DEBUG' => '1',
                // booting a kernel warns about the setup of the test image
                'OTEL_PHP_LOG_DESTINATION' => 'none',
            ],
            ['display_errors=stderr'],
        );

        /**
         * @var array{
         *     name: string,
         *     route: string|null,
         *     spans: list<string>,
         *     paths: array<array<string>>|null,
         *     thrown?: string,
         * } $result
         */
        $result = $process->result();
        // not an empty error output: the lowest versions report deprecations there
        self::assertSame(0, $process->exitCode, $process->errorOutput);
        self::assertStringNotContainsString('Warning: ', $process->errorOutput);
        $thrown = $result['thrown'] ?? 'nothing thrown';
        self::assertSame(($environment['TEST_CATCH'] ?? '1') === '0', isset($result['thrown']), $thrown);

        return $result;
    }
}
