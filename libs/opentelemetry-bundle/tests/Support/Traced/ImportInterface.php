<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Traced;

use OpenTelemetry\API\Instrumentation\SpanAttribute;
use OpenTelemetry\API\Instrumentation\WithSpan;

interface ImportInterface
{
    #[WithSpan('import')]
    public function import(
        #[SpanAttribute]
        string $user,
        string $password,
    ): void;

    #[WithSpan('append')]
    public function append(#[SpanAttribute] string $first, string ...$rest): void;

    public function move(
        string $prefix,
        #[SpanAttribute('my-app.target')]
        string $target,
        string $password,
    ): void;
}
