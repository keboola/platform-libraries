<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Security\StorageApiToken\Assertion;

use GuzzleHttp\Psr7\Uri;
use Keboola\StorageApiBranch\Factory\ClientOptions;
use Psr\Http\Message\RequestInterface;
use Psr\Http\Message\UriInterface;

/**
 * {@see ClientOptions} has no option for the middlewares of the Storage client, so this adds them to
 * the construct options that the client wrapper passes to every client it builds.
 */
class AssertionStorageClientOptions extends ClientOptions
{
    public function __construct(
        private readonly AssertionCredential $credential,
    ) {
        parent::__construct();
    }

    /**
     * @return array<mixed>
     */
    public function getClientConstructOptions(): array
    {
        $options = parent::getClientConstructOptions();
        $storageUrl = new Uri((string) $this->getUrl());
        $credential = $this->credential;

        $options['middlewares'] = [
            static fn(callable $handler): callable => static function (
                RequestInterface $request,
                array $requestOptions,
            ) use (
                $handler,
                $credential,
                $storageUrl,
            ) {
                // Credentials go to the Storage API only, never to a redirect target.
                if (self::isSameOrigin($request->getUri(), $storageUrl)) {
                    $request = $credential($request);
                }

                return $handler($request, $requestOptions);
            },
        ];

        return $options;
    }

    private static function isSameOrigin(UriInterface $first, UriInterface $second): bool
    {
        return $first->getScheme() === $second->getScheme()
            && $first->getHost() === $second->getHost()
            && $first->getPort() === $second->getPort();
    }
}
