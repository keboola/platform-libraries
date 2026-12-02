<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Naming;

use Composer\InstalledVersions;
use ReflectionClass;
use RuntimeException;

/**
 * The first part of every attribute name of the installed `open-telemetry/sem-conv` (record 0006).
 *
 * @internal
 */
class SemanticConventionNamespaces
{
    private const ATTRIBUTE_CLASS_FILES = [
        'Attributes/*.php',
        'Incubating/Attributes/*.php',
        // archived, and still the only place of many namespaces
        'TraceAttributes.php',
        'ResourceAttributes.php',
    ];

    /**
     * @return list<string>
     */
    public static function all(): array
    {
        return self::read((string) InstalledVersions::getInstallPath('open-telemetry/sem-conv'));
    }

    /**
     * @return list<string>
     */
    public static function read(string $packageDirectory): array
    {
        $namespaces = [];
        foreach (self::ATTRIBUTE_CLASS_FILES as $pattern) {
            foreach (glob($packageDirectory . '/' . $pattern) ?: [] as $file) {
                /** @var class-string $class */
                $class = 'OpenTelemetry\\SemConv\\'
                    . str_replace('/', '\\', substr($file, strlen($packageDirectory) + 1, -strlen('.php')));
                foreach ((new ReflectionClass($class))->getConstants() as $name => $value) {
                    // the other constants are the URL of the schema and the values of enumerated attributes
                    if ($name !== 'SCHEMA_URL' && !str_contains($name, '_VALUE_') && is_string($value)) {
                        $namespaces[] = explode('.', $value, 2)[0];
                    }
                }
            }
        }

        // without any namespace the check of the app name would accept every name
        if ($namespaces === []) {
            throw new RuntimeException(sprintf(
                'No attribute namespace found in open-telemetry/sem-conv at "%s"',
                $packageDirectory,
            ));
        }
        $namespaces = array_unique($namespaces);
        sort($namespaces);

        return $namespaces;
    }
}
