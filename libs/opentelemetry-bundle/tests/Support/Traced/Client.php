<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Traced;

use LogicException;
use OpenTelemetry\API\Instrumentation\WithSpan;
use Symfony\Component\HttpClient\Exception\TransportException;
use Symfony\Contracts\HttpClient\HttpClientInterface;
use Symfony\Contracts\HttpClient\ResponseInterface;
use Symfony\Contracts\HttpClient\ResponseStreamInterface;

/**
 * An HTTP client of an application. auto-symfony hooks request() of every one, through the interface.
 */
class Client implements HttpClientInterface
{
    /**
     * @param array<mixed> $options
     */
    #[WithSpan('marked request')]
    public function request(string $method, string $url, array $options = []): ResponseInterface
    {
        throw new TransportException('no network in this test');
    }

    public function stream(ResponseInterface|iterable $responses, ?float $timeout = null): ResponseStreamInterface
    {
        throw new LogicException('not used');
    }

    /**
     * @param array<mixed> $options
     */
    public function withOptions(array $options): static
    {
        return $this;
    }
}
