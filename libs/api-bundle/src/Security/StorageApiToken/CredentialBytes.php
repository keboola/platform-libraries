<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Security\StorageApiToken;

use SensitiveParameter;
use Symfony\Component\HttpFoundation\Response;
use Symfony\Component\Security\Core\Exception\CustomUserMessageAuthenticationException;

/**
 * A credential is sent on in a header. An HTTP library which refuses a header value quotes it in its exception
 * message, so a credential with anything but visible ASCII is refused before it reaches one.
 */
final class CredentialBytes
{
    private const VISIBLE_ASCII_PATTERN = '/^[\x21-\x7E]+$/D';

    public static function assertSendable(#[SensitiveParameter] string $credential): void
    {
        if (preg_match(self::VISIBLE_ASCII_PATTERN, $credential) !== 1) {
            throw new CustomUserMessageAuthenticationException(
                'Invalid authentication token.',
                [],
                Response::HTTP_UNAUTHORIZED,
            );
        }
    }
}
