<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support;

/**
 * The CI job without the PHP extension protobuf sets TEST_WITHOUT_PROTOBUF=1 and removes the extension from the image
 * before the tests run. Every other run has the extension.
 */
final class Extensions
{
    public static function isProtobufExpected(): bool
    {
        return getenv('TEST_WITHOUT_PROTOBUF') !== '1';
    }
}
