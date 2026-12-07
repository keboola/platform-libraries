<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Redaction;

use Generator;
use Keboola\OpenTelemetryBundle\Redaction\RedactionAreas;
use Keboola\OpenTelemetryBundle\Redaction\ResourceRedactor;
use OpenTelemetry\SDK\Common\Attribute\Attributes;
use OpenTelemetry\SDK\Resource\ResourceInfo;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

class ResourceRedactorTest extends TestCase
{
    private const SHA = 'f2fd68dce10486b6d912adab71794a2318f4d4e1';
    private const TOKEN = '123-4567-SECRETcanary0123456789ABCDEFGHIJKLMNOPQR';

    /** @return Generator<string, array{string, string|list<string>}> */
    public static function deploymentAttributeProvider(): Generator
    {
        $tag = 'pr-test-9882-' . self::SHA;

        yield 'service.version' => ['service.version', $tag];
        yield 'deployment.environment.name' => ['deployment.environment.name', $tag];
        yield 'k8s.pod.name' => ['k8s.pod.name', 'job-' . $tag];
        yield 'k8s.container.image' => ['k8s.container.image', 'registry/app:' . $tag];
        yield 'container.image.tags' => ['container.image.tags', [$tag, 'latest']];
    }

    /** @param string|list<string> $value */
    #[DataProvider('deploymentAttributeProvider')]
    public function testKeepsAnImageTagInDeploymentAttributes(string $key, string|array $value): void
    {
        $redactor = new ResourceRedactor(RedactionAreas::all());

        $redacted = $redactor->redact(ResourceInfo::create(Attributes::create([$key => $value])));

        self::assertSame($value, $redacted->getAttributes()->get($key));
    }

    public function testRedactsATokenInOtherAttributes(): void
    {
        $redactor = new ResourceRedactor(RedactionAreas::all());

        $redacted = $redactor->redact(ResourceInfo::create(Attributes::create([
            'service.version' => 'v1',
            'deployment.note' => self::TOKEN,
            'custom.setting' => 'url https://x.test/?t=' . self::TOKEN,
            'custom.list' => ['a', self::TOKEN],
        ])));

        self::assertSame('v1', $redacted->getAttributes()->get('service.version'));
        self::assertSame('[redacted]', $redacted->getAttributes()->get('deployment.note'));
        self::assertSame('url https://x.test/?t=[redacted]', $redacted->getAttributes()->get('custom.setting'));
        self::assertSame(['a', '[redacted]'], $redacted->getAttributes()->get('custom.list'));
    }
}
