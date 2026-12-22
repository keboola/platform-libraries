<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Security\StorageApiToken\Assertion;

use SensitiveParameter;

/**
 * `POST /manage/internal/auth-bridge/assertions/exchange` with the credential of a caller as the subject.
 */
interface AssertionExchangerInterface
{
    /**
     * @param ?int $projectId Null when neither the request nor the credential names a project; it is then
     *     left out of the exchange request.
     * @param non-empty-string $subjectToken A credential from outside the platform, or an assertion to
     *     be replaced by a new one.
     * @param non-empty-string $purpose
     * @param ?string $clientIp IP address of the end user, sent as `X-KBC-Client-Ip`.
     * @throws AssertionExchangeException
     */
    public function exchange(
        ?int $projectId,
        #[SensitiveParameter]
        string $subjectToken,
        string $purpose,
        ?string $clientIp,
    ): ExchangedAssertion;
}
