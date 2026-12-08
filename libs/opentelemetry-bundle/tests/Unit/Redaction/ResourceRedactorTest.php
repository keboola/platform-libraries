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
    public static function nameAttributeProvider(): Generator
    {
        $tag = 'pr-test-9882-' . self::SHA;

        yield 'service.version' => ['service.version', $tag];
        yield 'deployment.environment' => ['deployment.environment', $tag];
        yield 'deployment.environment.name' => ['deployment.environment.name', $tag];
        yield 'k8s.pod.name' => ['k8s.pod.name', 'job-' . $tag];
        yield 'k8s.namespace.name' => ['k8s.namespace.name', 'ns-' . $tag];
        yield 'k8s.pod.uid' => ['k8s.pod.uid', 'uid-' . $tag];
        yield 'container.image.name' => ['container.image.name', 'registry/app:' . $tag];
        yield 'container.image.tags' => ['container.image.tags', [$tag, 'latest']];
        yield 'container.image.id' => ['container.image.id', $tag];
    }

    /** @param string|list<string> $value */
    #[DataProvider('nameAttributeProvider')]
    public function testKeepsAnImageTagInTheKeysThatHoldNames(string $key, string|array $value): void
    {
        $redactor = new ResourceRedactor(RedactionAreas::all());

        $redacted = $redactor->redact(ResourceInfo::create(Attributes::create([$key => $value])));

        self::assertSame($value, $redacted->getAttributes()->get($key));
    }

    /** @return Generator<string, array{string}> */
    public static function otherAttributeProvider(): Generator
    {
        yield 'service.namespace' => ['service.namespace'];
        yield 'a longer key that starts like service.version' => ['service.versions'];
        yield 'a sub key of service.version' => ['service.version.note'];
        yield 'a key that starts like deployment.environment' => ['deployment.environment_token'];
        yield 'a sub key of deployment.environment' => ['deployment.environment.note'];
        yield 'deployment.note' => ['deployment.note'];
        yield 'a label of a pod' => ['k8s.pod.label.token'];
        yield 'a label of a pod called name' => ['k8s.pod.label.name'];
        yield 'an annotation of a pod' => ['k8s.pod.annotation.note'];
        yield 'another key of a pod' => ['k8s.pod.note'];
        yield 'a sub key of a name' => ['k8s.pod.name.note'];
        yield 'a key of the container image that holds no name' => ['container.image.note'];
        yield 'custom.setting' => ['custom.setting'];
    }

    #[DataProvider('otherAttributeProvider')]
    public function testRedactsATokenInEveryOtherKey(string $key): void
    {
        $redactor = new ResourceRedactor(RedactionAreas::all());

        $redacted = $redactor->redact(ResourceInfo::create(Attributes::create([
            $key => 'a ' . self::TOKEN . ' b',
        ])));

        self::assertSame('a [redacted] b', $redacted->getAttributes()->get($key));
    }

    public static function prefixedTokenProvider(): Generator
    {
        yield 'service.version' => ['service.version'];
        yield 'deployment.environment.name' => ['deployment.environment.name'];
        yield 'k8s.pod.name' => ['k8s.pod.name'];
        yield 'container.image.name' => ['container.image.name'];
    }

    #[DataProvider('prefixedTokenProvider')]
    public function testRedactsAPrefixedTokenInTheKeysThatHoldNames(string $key): void
    {
        $redactor = new ResourceRedactor(RedactionAreas::all());

        $redacted = $redactor->redact(ResourceInfo::create(Attributes::create([
            $key => 'v kbc_at_SECRET-CANARY_x w',
        ])));

        self::assertSame('v [redacted] w', $redacted->getAttributes()->get($key));
    }

    public function testRedactsAPrefixedTokenInAListOfTags(): void
    {
        $redactor = new ResourceRedactor(RedactionAreas::all());

        $redacted = $redactor->redact(ResourceInfo::create(Attributes::create([
            'container.image.tags' => ['kbc_at_SECRET-CANARY', 'pr-test-9882-' . self::SHA],
        ])));

        self::assertSame(
            ['[redacted]', 'pr-test-9882-' . self::SHA],
            $redacted->getAttributes()->get('container.image.tags'),
        );
    }

    public function testRedactsATokenInAListOfAnotherKey(): void
    {
        $redactor = new ResourceRedactor(RedactionAreas::all());

        $redacted = $redactor->redact(ResourceInfo::create(Attributes::create([
            'custom.list' => ['a', self::TOKEN],
        ])));

        self::assertSame(['a', '[redacted]'], $redacted->getAttributes()->get('custom.list'));
    }
}
