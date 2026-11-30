<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Naming;

use Keboola\OpenTelemetryBundle\Naming\SemanticConventionNamespaces;
use PHPUnit\Framework\TestCase;
use RuntimeException;

class SemanticConventionNamespacesTest extends TestCase
{
    public function testReadsTheNamespacesOfTheInstalledPackage(): void
    {
        $namespaces = SemanticConventionNamespaces::all();

        // from the stable, the incubating and the archived attribute classes
        foreach (['http', 'db', 'url', 'server', 'messaging', 'rpc', 'process', 'k8s', 'app', 'gen_ai'] as $expected) {
            self::assertContains($expected, $namespaces);
        }
    }

    public function testDoesNotTakeAttributeValuesForNamespaces(): void
    {
        $namespaces = SemanticConventionNamespaces::all();

        // each is the first part of a value, such as "microsoft.sql_server", or a whole value
        foreach (['microsoft', 'sap', 'softwareag', 'actian', 'GET', 'https:', ''] as $unexpected) {
            self::assertNotContains($unexpected, $namespaces);
        }
    }

    public function testFailsWhenThePackageHasNoNamespaceToRead(): void
    {
        $this->expectException(RuntimeException::class);
        $this->expectExceptionMessage('open-telemetry/sem-conv');

        SemanticConventionNamespaces::read(__DIR__);
    }
}
