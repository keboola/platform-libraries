<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Redaction;

use OpenTelemetry\SDK\Common\Attribute\Attributes;
use OpenTelemetry\SDK\Resource\ResourceInfo;
use WeakMap;

/**
 * Removes tokens from the resource, and the command of the process where it can hold secrets (record 0027), in
 * the areas that are on (record 0035).
 *
 * @internal
 */
class ResourceRedactor
{
    // The keys that hold the name of a build or of a place, which has the platform or the operator set: a build tag
    // such as `pr-test-<build number>-<sha>` has the shape of a numbered token (record 0042).
    private const NAME_KEYS = '~^(?:service\.version|deployment\.environment(?:\.name)?'
        . '|container\.image\.(?:name|tags?|id|repo_digests)|k8s\.[a-z_]+\.(?:name|uid))$~';

    /** @var WeakMap<ResourceInfo, ResourceInfo> */
    private WeakMap $redacted;

    public function __construct(private readonly RedactionAreas $areas)
    {
        $this->redacted = new WeakMap();
    }

    public function redact(ResourceInfo $resource): ResourceInfo
    {
        return $this->redacted[$resource] ??= $this->removeSecrets($resource);
    }

    private function removeSecrets(ResourceInfo $resource): ResourceInfo
    {
        $attributes = $resource->getAttributes()->toArray();
        $kept = $attributes;
        if ($this->areas->process) {
            unset($kept['process.command_args'], $kept['process.command_line']);
            // Outside the command line, the SDK takes the command from argv, which holds the query of the request.
            if (!in_array($kept['process.runtime.name'] ?? null, ['cli', 'phpdbg'], true)) {
                unset($kept['process.command']);
            }
        }

        if ($this->areas->token) {
            foreach ($kept as $key => $value) {
                $redact = preg_match(self::NAME_KEYS, (string) $key) === 1
                    ? TokenRedactor::redactPrefixed(...)
                    : TokenRedactor::redact(...);
                if (is_string($value)) {
                    $kept[$key] = $redact($value);
                } elseif (is_array($value)) {
                    $kept[$key] = array_map(
                        static fn(mixed $item): mixed => is_string($item) ? $redact($item) : $item,
                        $value,
                    );
                }
            }
        }

        if ($kept === $attributes) {
            return $resource;
        }

        return ResourceInfo::create(
            Attributes::create($kept),
            $resource->getSchemaUrl(),
        );
    }
}
