<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Redaction;

use OpenTelemetry\SDK\Common\Attribute\Attributes;
use OpenTelemetry\SDK\Resource\ResourceInfo;
use WeakMap;

/**
 * Removes the command of the process from the resource where it can hold secrets (record 0027).
 */
class ResourceRedactor
{
    /** @var WeakMap<ResourceInfo, ResourceInfo> */
    private WeakMap $redacted;

    public function __construct()
    {
        $this->redacted = new WeakMap();
    }

    public function redact(ResourceInfo $resource): ResourceInfo
    {
        return $this->redacted[$resource] ??= $this->removeCommand($resource);
    }

    private function removeCommand(ResourceInfo $resource): ResourceInfo
    {
        $attributes = $resource->getAttributes()->toArray();
        $kept = $attributes;
        unset($kept['process.command_args'], $kept['process.command_line']);
        // Outside the command line, the SDK takes the command from argv, which holds the query of the request.
        if (!in_array($kept['process.runtime.name'] ?? null, ['cli', 'phpdbg'], true)) {
            unset($kept['process.command']);
        }

        if (count($kept) === count($attributes)) {
            return $resource;
        }

        return ResourceInfo::create(
            Attributes::create($kept),
            $resource->getSchemaUrl(),
        );
    }
}
