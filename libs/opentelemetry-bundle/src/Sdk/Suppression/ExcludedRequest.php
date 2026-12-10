<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Sdk\Suppression;

use OpenTelemetry\API\Behavior\LogsMessagesTrait;
use OpenTelemetry\SDK\Common\Configuration\Configuration;
use OpenTelemetry\SDK\Common\Configuration\Variables;
use OpenTelemetry\SDK\SdkAutoloader;
use Symfony\Component\HttpFoundation\Request;
use Symfony\Component\HttpKernel\HttpKernelInterface;
use Symfony\Component\HttpKernel\TerminableInterface;

use function OpenTelemetry\Instrumentation\hook;

/**
 * Whether the request that the kernel is serving matches OTEL_PHP_EXCLUDED_URLS (record 0050). The SDK reads that
 * setting once, when PHP starts, which is once per request only in a web server that starts PHP for each one.
 *
 * @internal
 */
final class ExcludedRequest
{
    use LogsMessagesTrait;

    private static bool $excluded = false;

    public static function register(): void
    {
        if (!function_exists('OpenTelemetry\Instrumentation\hook')) {
            return;
        }
        // PHP has started for an excluded request, and the SDK is not set up. The SDK has warned about an invalid
        // entry in that check already.
        if (@SdkAutoloader::isExcludedUrl()) {
            return;
        }
        $patterns = self::validPatterns(Configuration::getList(Variables::OTEL_PHP_EXCLUDED_URLS, []));
        if ($patterns === []) {
            return;
        }

        // Called for the kernel of the application and for the HttpKernel under it. The hook of a class runs before
        // the hook of its interface, so only the outer call is early enough to come before the server span.
        hook(
            HttpKernelInterface::class,
            'handle',
            pre: static fn(object $kernel, array $params) => self::decide($patterns, $params),
        );
        hook(TerminableInterface::class, 'terminate', post: static function (): void {
            self::$excluded = false;
        });
    }

    /**
     * @param list<string> $patterns
     * @param array<array-key, mixed> $params the arguments of HttpKernelInterface::handle()
     */
    private static function decide(array $patterns, array $params): void
    {
        $request = $params[0] ?? null;
        $type = $params[1] ?? HttpKernelInterface::MAIN_REQUEST;
        if ($request instanceof Request && $type === HttpKernelInterface::MAIN_REQUEST) {
            self::$excluded = self::matches($patterns, $request->getRequestUri());
        }
    }

    public static function isActive(): bool
    {
        return self::$excluded;
    }

    /**
     * @param list<string> $patterns
     */
    public static function matches(array $patterns, string $uri): bool
    {
        foreach ($patterns as $pattern) {
            if (preg_match(sprintf('|%s|', $pattern), $uri) === 1) {
                return true;
            }
        }

        return false;
    }

    /**
     * @param array<array-key, mixed> $patterns
     * @return list<string>
     */
    private static function validPatterns(array $patterns): array
    {
        $valid = [];
        $hasEmpty = false;
        foreach ($patterns as $pattern) {
            if (!is_string($pattern)) {
                continue;
            }
            if ($pattern === '') {
                $hasEmpty = true;
                continue;
            }
            if (@preg_match(sprintf('|%s|', $pattern), '') === false) {
                self::logWarning(sprintf('OTEL_PHP_EXCLUDED_URLS has an invalid regular expression: %s', $pattern));
                continue;
            }
            $valid[] = $pattern;
        }
        if ($hasEmpty) {
            self::logWarning(
                'An empty entry in OTEL_PHP_EXCLUDED_URLS is ignored in a worker. A web server takes it as a match'
                . ' for every URL, so no request is traced there',
            );
        }

        return $valid;
    }
}
