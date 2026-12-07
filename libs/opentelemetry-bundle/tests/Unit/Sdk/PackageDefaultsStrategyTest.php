<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Sdk;

use Keboola\OpenTelemetryBundle\Sdk\PackageDefaults;
use PHPUnit\Framework\TestCase;

class PackageDefaultsStrategyTest extends TestCase
{
    private const VARIABLE = 'OTEL_EXPERIMENTAL_SPAN_SUPPRESSION_STRATEGY';

    public function testTheDefaultStrategyIsTheOneOfThePackage(): void
    {
        self::assertSame('kbc_spankind', (new PackageDefaults())->retrieveValue(self::VARIABLE));
    }

    public function testTheFallbackIsTheStrategyOfTheSdk(): void
    {
        $defaults = new PackageDefaults('spankind');

        self::assertTrue($defaults->hasVariable(self::VARIABLE));
        self::assertSame('spankind', $defaults->retrieveValue(self::VARIABLE));
    }
}
