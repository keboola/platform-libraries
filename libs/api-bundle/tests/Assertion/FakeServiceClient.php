<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Tests\Assertion;

use Keboola\ServiceClient\ServiceClient;
use Keboola\ServiceClient\ServiceDnsType;

class FakeServiceClient extends ServiceClient
{
    /**
     * @param non-empty-string $connectionUrl
     */
    public function __construct(
        private readonly string $connectionUrl,
    ) {
        parent::__construct('keboola.com');
    }

    public function getConnectionServiceUrl(?ServiceDnsType $dnsType = null): string
    {
        return $this->connectionUrl;
    }
}
