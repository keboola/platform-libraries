<?php

declare(strict_types=1);

namespace Keboola\ApiBundle\Security\StorageApiToken\Assertion;

use RuntimeException;
use SensitiveParameter;
use WeakMap;

/**
 * Holds a secret where dumpers do not reach it. Symfony's VarDumper walks private properties and the
 * variables a closure captured, so the value is kept in a static map and the object itself is empty.
 * The entry goes away with the object.
 */
final class HiddenSecret
{
    /** @var ?WeakMap<self, non-empty-string> */
    private static ?WeakMap $values = null;

    /**
     * @param non-empty-string $value
     */
    public function __construct(#[SensitiveParameter] string $value)
    {
        self::$values ??= new WeakMap();
        self::$values[$this] = $value;
    }

    /**
     * @return non-empty-string
     */
    public function reveal(): string
    {
        $value = self::$values[$this] ?? null;
        assert($value !== null);

        return $value;
    }

    public function __clone()
    {
        throw new RuntimeException('HiddenSecret cannot be cloned');
    }

    public function __serialize(): array
    {
        throw new RuntimeException('HiddenSecret cannot be serialized');
    }
}
