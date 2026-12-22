<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Security\StorageApiToken\Assertion;

use RuntimeException;
use SensitiveParameter;

final readonly class ExchangedAssertion
{
    /**
     * @param non-empty-string $assertion
     * @param positive-int $expiresIn Seconds of life left when Connection issued the assertion.
     * @param array<mixed> $tokenDetail Same payload as Storage's tokens/verify, without a token value.
     */
    public function __construct(
        #[SensitiveParameter]
        public string $assertion,
        public int $expiresIn,
        public int $projectId,
        public array $tokenDetail,
    ) {
    }

    /**
     * @return array<string, mixed>
     */
    public function __debugInfo(): array
    {
        return ['assertion' => '***', 'expiresIn' => $this->expiresIn, 'projectId' => $this->projectId];
    }

    public function __serialize(): array
    {
        throw new RuntimeException('ExchangedAssertion cannot be serialized: it holds a secret token');
    }
}
