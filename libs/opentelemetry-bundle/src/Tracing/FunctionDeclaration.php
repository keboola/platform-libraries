<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tracing;

use OpenTelemetry\API\Instrumentation\SpanAttribute;
use OpenTelemetry\API\Instrumentation\WithSpan;
use ReflectionClass;
use ReflectionMethod;
use Throwable;

/**
 * What the code declares for a function that the extension has given to the handlers of #[WithSpan] (record 0011).
 *
 * @internal
 */
class FunctionDeclaration
{
    /** @var array<string, self|false> */
    private static array $found = [];

    /**
     * @param array<mixed>|null $spanAttributes the attributes of #[WithSpan], null to use what the extension reads
     * @param array<int, string> $parameterKeys the attribute key of each marked parameter, by its position
     */
    private function __construct(
        private readonly ?array $spanAttributes = null,
        private readonly array $parameterKeys = [],
    ) {
    }

    /**
     * Null when the function must get no span.
     */
    public static function find(?string $class, string $function): ?self
    {
        $declaration = self::$found[$class . '::' . $function] ??= self::read($class, $function) ?? false;

        return $declaration === false ? null : $declaration;
    }

    /**
     * @param array<mixed> $params
     * @param array<mixed> $fromExtension
     * @return array<mixed>
     */
    public function attributes(array $params, array $fromExtension): array
    {
        if ($this->spanAttributes === null) {
            return $fromExtension;
        }

        $attributes = $this->spanAttributes;
        foreach ($this->parameterKeys as $position => $key) {
            $value = $params[$position] ?? null;
            if (is_scalar($value) || is_array($value)) {
                $attributes[$key] = $value;
            }
        }

        return $attributes;
    }

    private static function read(?string $class, string $function): ?self
    {
        // The extension keeps the hook that it makes for a marked function under the name of the function, and
        // PHP 8.2 and 8.3 name every closure of a namespace the same: other closures would get the span too.
        if (str_contains($function, '{closure')) {
            return null;
        }
        if ($class === null || !class_exists($class)) {
            return new self();
        }

        $reflection = new ReflectionClass($class);
        if (!$reflection->hasMethod($function)) {
            return new self();
        }
        $declarations = [$reflection->getMethod($function)];
        foreach ($reflection->getInterfaces() as $interface) {
            if ($interface->hasMethod($function)) {
                $declarations[] = $interface->getMethod($function);
            }
        }

        // The extension also keeps that hook for the subclasses of the class: it would trace an override without
        // the attribute, but only when the parent method ran first.
        $withSpan = null;
        foreach ($declarations as $declaration) {
            $withSpan ??= $declaration->getAttributes(WithSpan::class)[0] ?? null;
        }
        if ($withSpan === null) {
            return null;
        }
        if (count($declarations) === 1) {
            return new self();
        }

        // With an interface, the extension can read #[SpanAttribute] of one parameter for another one, and so
        // record an argument that the code has not marked.
        return new self(
            self::spanAttributes($withSpan->getArguments(...)),
            self::parameterKeys($declarations),
        );
    }

    /**
     * @param callable(): array<mixed> $arguments
     * @return array<mixed>
     */
    private static function spanAttributes(callable $arguments): array
    {
        try {
            $read = $arguments();
            $attributes = $read['attributes'] ?? $read[2] ?? [];

            return is_array($attributes) ? $attributes : [];
        } catch (Throwable) {
            return [];
        }
    }

    /**
     * @param non-empty-list<ReflectionMethod> $declarations the method itself first
     * @return array<int, string>
     */
    private static function parameterKeys(array $declarations): array
    {
        $keys = [];
        foreach ($declarations[0]->getParameters() as $position => $parameter) {
            foreach ($declarations as $declaration) {
                $marker = ($declaration->getParameters()[$position] ?? null)
                    ?->getAttributes(SpanAttribute::class)[0] ?? null;
                if ($marker === null) {
                    continue;
                }
                try {
                    $arguments = $marker->getArguments();
                    $name = $arguments['name'] ?? $arguments[0] ?? null;
                    $keys[$position] = is_string($name) ? $name : $parameter->getName();
                } catch (Throwable) {
                    // a name that cannot be read: the argument is not recorded
                }
                break;
            }
        }

        return $keys;
    }
}
