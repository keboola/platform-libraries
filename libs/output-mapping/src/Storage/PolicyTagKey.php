<?php

declare(strict_types=1);

namespace Keboola\OutputMapping\Storage;

/**
 * Storage identifies a policy tag by its location, taxonomy and tag id and ignores the project part, which
 * BigQuery writes by id in one place and by number in another. Storage also returns a tag of the configured
 * taxonomy in that taxonomy's form, which may differ from the form in the configuration.
 */
final class PolicyTagKey
{
    public static function of(string $policyTag): string
    {
        $position = strpos($policyTag, '/locations/');
        return $position === false ? $policyTag : substr($policyTag, $position + 1);
    }
}
