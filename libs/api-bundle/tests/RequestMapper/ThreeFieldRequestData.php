<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Tests\RequestMapper;

class ThreeFieldRequestData
{
    public function __construct(
        public readonly string $name,
        public readonly int $count,
        public readonly bool $enabled,
    ) {
    }
}
