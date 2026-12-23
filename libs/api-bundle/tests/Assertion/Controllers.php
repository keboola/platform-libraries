<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Tests\Assertion;

use Keboola\ApiBundle\Attribute\ApplicationTokenAuth;
use Keboola\ApiBundle\Attribute\StorageApiTokenAuth;

// phpcs:disable PSR1.Classes.ClassDeclaration.MultipleClasses

#[StorageApiTokenAuth]
class StorageController
{
    public function __invoke(): void
    {
    }
}

#[StorageApiTokenAuth(passOnBearer: true)]
class PassOnController
{
    public function __invoke(): void
    {
    }
}

#[StorageApiTokenAuth(features: ['missing-feature'])]
#[StorageApiTokenAuth(features: ['queuev2'])]
class TwoFeatureController
{
    public function __invoke(): void
    {
    }
}

#[ApplicationTokenAuth]
#[StorageApiTokenAuth]
class ApplicationFirstController
{
    public function __invoke(): void
    {
    }
}

#[StorageApiTokenAuth]
#[ApplicationTokenAuth]
class StorageFirstController
{
    public function __invoke(): void
    {
    }
}

#[StorageApiTokenAuth(acceptJobPlatformPod: true)]
class JobPlatformPodController
{
    public function __invoke(): void
    {
    }
}

#[StorageApiTokenAuth]
#[StorageApiTokenAuth(acceptJobPlatformPod: true)]
class PodSecondAttributeController
{
    public function __invoke(): void
    {
    }
}

#[StorageApiTokenAuth(acceptJobPlatformPod: true)]
#[StorageApiTokenAuth]
class PodFirstAttributeController
{
    public function __invoke(): void
    {
    }
}
