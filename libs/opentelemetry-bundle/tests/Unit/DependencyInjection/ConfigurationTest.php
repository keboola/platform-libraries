<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\DependencyInjection;

use Generator;
use Keboola\OpenTelemetryBundle\DependencyInjection\Configuration;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Symfony\Component\Config\Definition\Exception\InvalidConfigurationException;
use Symfony\Component\Config\Definition\Processor;

class ConfigurationTest extends TestCase
{
    public function testDefaults(): void
    {
        self::assertSame(
            [
                'app_name' => 'my-app',
                'console' => [
                    'enabled' => true,
                    'untraced_commands' => [],
                ],
                'messenger' => [
                    'enabled' => true,
                    'propagation' => true,
                ],
                'logs' => [
                    'processor' => true,
                    'swap_json_formatter' => true,
                ],
            ],
            $this->process(['app_name' => 'my-app']),
        );
    }

    public function testEveryKeyCanBeOverridden(): void
    {
        $config = [
            'app_name' => 'other-app',
            'console' => [
                'enabled' => false,
                'untraced_commands' => ['app:consume-queue', 'app:publish-metrics'],
            ],
            'messenger' => [
                'enabled' => false,
                'propagation' => false,
            ],
            'logs' => [
                'processor' => false,
                'swap_json_formatter' => false,
            ],
        ];

        self::assertSame($config, $this->process($config));
    }

    public function testUntracedCommandsFromMultipleFilesAreMerged(): void
    {
        $config = $this->process(
            ['app_name' => 'other-app', 'console' => ['untraced_commands' => ['app:first']]],
            ['console' => ['untraced_commands' => ['app:second']]],
        );

        self::assertIsArray($config['console']);
        self::assertSame(['app:first', 'app:second'], $config['console']['untraced_commands']);
    }

    public static function invalidConfigProvider(): Generator
    {
        yield 'missing app_name' => [
            'config' => [],
            'expectedMessage' => 'The child config "app_name" under "keboola_open_telemetry" must be configured',
        ];
        yield 'null app_name' => [
            'config' => ['app_name' => null],
            'expectedMessage' => 'The path "keboola_open_telemetry.app_name" cannot contain an empty value',
        ];
        yield 'empty app_name' => [
            'config' => ['app_name' => ''],
            'expectedMessage' => 'The path "keboola_open_telemetry.app_name" cannot contain an empty value',
        ];
        yield 'non-string app_name' => [
            'config' => ['app_name' => 123],
            'expectedMessage' => 'app_name must be a string',
        ];
        yield 'app_name that is a semantic-convention namespace' => [
            'config' => ['app_name' => 'http'],
            'expectedMessage' => 'app_name "http" starts with a semantic-convention namespace',
        ];
        yield 'app_name inside a semantic-convention namespace' => [
            'config' => ['app_name' => 'k8s.my-app'],
            'expectedMessage' => 'app_name "k8s.my-app" starts with a semantic-convention namespace',
        ];
        $format = ' is not a valid name: use lowercase letters, digits, "_", "." and "-", and start with a letter';
        $invalidNames = [
            'in capitals' => 'HTTP',
            'with a capital first letter' => 'MyApp',
            'with a capital inside' => 'myApp',
            'with a capital after the first dot' => 'my-app.Sub',
            'that starts with a digit' => '1app',
            'that starts with a separator' => '.app',
            'with a space' => 'my app',
            'with a new line at the end' => "my-app\n",
        ];
        foreach ($invalidNames as $case => $name) {
            yield 'app_name ' . $case => [
                'config' => ['app_name' => $name],
                'expectedMessage' => 'app_name ' . json_encode($name) . $format,
            ];
        }
        yield 'empty untraced command' => [
            'config' => ['app_name' => 'my-app', 'console' => ['untraced_commands' => ['']]],
            'expectedMessage' => 'cannot contain an empty value',
        ];
        yield 'non-string untraced command' => [
            'config' => ['app_name' => 'my-app', 'console' => ['untraced_commands' => [123]]],
            'expectedMessage' => 'untraced_commands must contain command names',
        ];
        yield 'unknown key' => [
            'config' => ['app_name' => 'my-app', 'tracing' => true],
            'expectedMessage' => 'Unrecognized option "tracing"',
        ];
    }

    public static function appNameProvider(): Generator
    {
        yield 'hyphenated' => ['my-app'];
        yield 'every allowed character' => ['a1_b-c.d2'];
        yield 'longer than a namespace' => ['httpd'];
        yield 'namespace after the first dot' => ['example.http'];
    }

    #[DataProvider('appNameProvider')]
    public function testAcceptsAnAppNameOutsideTheSemanticConventionNamespaces(string $appName): void
    {
        self::assertSame($appName, $this->process(['app_name' => $appName])['app_name']);
    }

    /**
     * @param array<string, mixed> $config
     */
    #[DataProvider('invalidConfigProvider')]
    public function testInvalidConfig(array $config, string $expectedMessage): void
    {
        $this->expectException(InvalidConfigurationException::class);
        $this->expectExceptionMessage($expectedMessage);

        $this->process($config);
    }

    /**
     * @param array<string, mixed> ...$configs
     * @return array<mixed>
     */
    private function process(array ...$configs): array
    {
        return (new Processor())->processConfiguration(new Configuration(), $configs);
    }
}
