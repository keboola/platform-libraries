<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Traced;

class OverridingStep extends BaseStep
{
    public function execute(): void
    {
        parent::execute();
    }
}
