<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Attribute;

use Attribute;

#[Attribute(Attribute::TARGET_CLASS | Attribute::TARGET_METHOD | Attribute::IS_REPEATABLE)]
class StorageApiTokenAuth implements AuthAttributeInterface
{
    public function __construct(
        /** @var list<string> */ public readonly array $features = [],
        /**
         * Per-route opt-in to the bearer pass-on auth way: when true, Connection programmatic
         * bearer tokens (`kbc_at_*` / `kbc_pat_*`) are verified directly against Storage's
         * `GET /v2/storage/tokens/verify` (with `Authorization: Bearer …` + `X-KBC-ProjectId`)
         * and the resolved token keeps the bearer as its value with token type BEARER, instead of
         * being exchanged for a legacy Storage token via the auth-bridge resolver. Default
         * false keeps the exchange path, so existing routes are unchanged until they opt in.
         */
        public readonly bool $passOnBearer = false,
    ) {
    }
}
