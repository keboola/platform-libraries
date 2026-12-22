<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Security\StorageApiToken\Assertion;

use Closure;
use Keboola\ApiClientBase\Auth\RequestAuthenticatorInterface;
use Psr\Http\Message\RequestInterface;
use RuntimeException;
use SensitiveParameter;
use Throwable;

/**
 * The assertion of one incoming request. Every outgoing call reads it from here, so a request that
 * outlives the assertion gets a new one before the old one ends. It lives as long as the token of
 * the request and is never shared between requests.
 */
final class AssertionCredential implements RequestAuthenticatorInterface
{
    private ?int $renewAt = null;
    private ?Throwable $failure = null;

    /**
     * @param non-empty-string $assertion
     * @param ?int $expiresIn Seconds of life left, null when unknown (the assertion is then never renewed).
     * @param Closure(non-empty-string): ExchangedAssertion $renew Gets the current assertion and returns
     *     a new one; throws when that is not possible.
     * @param Closure(): int $clock
     */
    public function __construct(
        #[SensitiveParameter]
        private string $assertion,
        ?int $expiresIn,
        public readonly int $projectId,
        public readonly ?string $clientIp,
        private readonly RequestAuthenticatorInterface $serviceIdentity,
        private readonly Closure $renew,
        private readonly int $renewBeforeExpiry,
        private readonly Closure $clock,
    ) {
        $this->scheduleRenewal($expiresIn);
    }

    /**
     * The assertion as it is, without renewing it: for building clients and tokens, which make no call.
     *
     * @return non-empty-string
     */
    public function held(): string
    {
        return $this->assertion;
    }

    /**
     * @return non-empty-string
     */
    public function current(): string
    {
        if ($this->failure !== null) {
            throw $this->failure;
        }

        if ($this->renewAt !== null && ($this->clock)() >= $this->renewAt) {
            try {
                $renewed = ($this->renew)($this->assertion);
                if ($renewed->projectId !== $this->projectId) {
                    throw new RuntimeException('The renewed assertion is for another project.');
                }
            } catch (Throwable $e) {
                // A failed exchange ends the request: later calls must not go on with the old assertion.
                $this->failure = $e;
                throw $e;
            }
            $this->assertion = $renewed->assertion;
            $this->scheduleRenewal($renewed->expiresIn);
        }

        return $this->assertion;
    }

    public function __invoke(RequestInterface $request): RequestInterface
    {
        return AssertionTransport::apply(
            $request,
            $this->current(),
            $this->projectId,
            $this->clientIp,
            $this->serviceIdentity,
        );
    }

    /**
     * An assertion that lives shorter than twice the margin is renewed halfway, otherwise an expiry
     * capped by the credential would renew it on every call.
     */
    private function scheduleRenewal(?int $expiresIn): void
    {
        $this->renewAt = $expiresIn === null
            ? null
            : ($this->clock)() + max($expiresIn - $this->renewBeforeExpiry, intdiv($expiresIn, 2));
    }

    /**
     * @return array<string, mixed>
     */
    public function __debugInfo(): array
    {
        return ['assertion' => '***', 'projectId' => $this->projectId];
    }

    public function __serialize(): array
    {
        throw new RuntimeException('AssertionCredential cannot be serialized: it holds a secret token');
    }
}
