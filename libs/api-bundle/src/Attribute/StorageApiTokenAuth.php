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
        /**
         * The token of a pod is never used directly, except with true: the route then takes the token of the
         * platform containers of a job (`principalKind` of the verify answer is `jobPlatformPod`). The pod of a
         * data app is exchanged for an assertion on every route while an assertion switch is on.
         */
        public readonly bool $acceptJobPlatformPod = false,
    ) {
    }
}
