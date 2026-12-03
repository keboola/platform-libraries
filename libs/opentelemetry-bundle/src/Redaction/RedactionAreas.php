<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Redaction;

/**
 * The areas of the rules of record 0027 that `KBC_OTEL_REDACTION` turns on (record 0035).
 *
 * @internal
 */
final class RedactionAreas
{
    public const URL = 'url';
    public const ERROR = 'error';
    public const HEADER = 'header';
    public const SQL = 'sql';
    public const TOKEN = 'token';
    public const PROCESS = 'process';
    public const ALL = [self::URL, self::ERROR, self::HEADER, self::SQL, self::TOKEN, self::PROCESS];

    private const ON = ['on', 'true', '1', 'yes'];
    private const OFF = ['off', 'false', '0', 'no'];

    /**
     * @param list<self::*> $names
     * @param bool $unknown the setting had a value that is not known, so every area is on
     */
    private function __construct(
        private readonly array $names,
        public readonly bool $unknown = false,
    ) {
    }

    public static function all(): self
    {
        return new self(self::ALL);
    }

    /**
     * @param string|null $value null while the setting is not made
     */
    public static function fromSetting(?string $value): self
    {
        if ($value === null) {
            return self::all();
        }
        $value = strtolower(trim($value));
        if (in_array($value, self::ON, true)) {
            return self::all();
        }
        if (in_array($value, self::OFF, true)) {
            return new self([]);
        }

        $items = array_filter(array_map('trim', explode(',', $value)), static fn(string $item): bool => $item !== '');
        // a value without any area must not turn redaction off
        if ($items === [] || array_diff($items, self::ALL) !== []) {
            return new self(self::ALL, true);
        }

        return new self(array_values(array_intersect(self::ALL, $items)));
    }

    public function has(string $area): bool
    {
        return in_array($area, $this->names, true);
    }

    /**
     * @return list<self::*> in the order of ALL
     */
    public function names(): array
    {
        return $this->names;
    }

    public function isAll(): bool
    {
        return count($this->names) === count(self::ALL);
    }

    public function isNone(): bool
    {
        return $this->names === [];
    }
}
