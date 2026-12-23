<?php

declare(strict_types=1);

namespace Keboola\PermissionChecker\Authz;

/**
 * Who decides what a token may do in its project.
 */
enum AuthzStage
{
    /** The rule of the check decides, Connection is not asked. */
    case LEGACY;

    /** The rule of the check decides, Connection is asked and a difference is recorded. */
    case SHADOW;

    /** The answer of Connection decides. */
    case ENFORCED;

    private const SHADOW_FEATURE = 'authz-shadow';

    private const ENFORCED_FEATURES = ['authz-compatible', 'authz-fine-grained', 'authz-legacy-retired'];

    /**
     * A project holds at most one stage feature. Should it hold more, the strictest one wins.
     *
     * @param array<mixed> $projectFeatures
     */
    public static function fromProjectFeatures(array $projectFeatures): self
    {
        if (array_intersect(self::ENFORCED_FEATURES, $projectFeatures) !== []) {
            return self::ENFORCED;
        }

        return in_array(self::SHADOW_FEATURE, $projectFeatures, true) ? self::SHADOW : self::LEGACY;
    }
}
