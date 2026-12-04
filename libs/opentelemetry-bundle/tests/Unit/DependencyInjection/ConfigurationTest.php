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
                'messenger' => [
                    'enabled' => true,
                    'propagation' => true,
                ],
                'console' => [
                    'untraced_commands' => ['messenger:consume', 'cache:*', 'assets:*'],
                ],
                'logs' => [
                    'processor' => true,
                    'decorate_json_formatter' => true,
                ],
                'build_warnings' => [
                    'missing_protobuf' => true,
                ],
            ],
            $this->process(['app_name' => 'my-app']),
        );
    }

    public function testTheAppNameDefaultsToTheParameter(): void
    {
        self::assertSame('%app_name%', $this->process([])['app_name']);
    }

    public function testEveryKeyCanBeOverridden(): void
    {
        $config = [
            'app_name' => 'other-app',
            'messenger' => [
                'enabled' => false,
                'propagation' => false,
            ],
            'console' => [
                'untraced_commands' => ['app:daemon', 'app:worker-*'],
            ],
            'logs' => [
                'processor' => false,
                'decorate_json_formatter' => false,
            ],
            'build_warnings' => [
                'missing_protobuf' => false,
            ],
        ];

        self::assertSame($config, $this->process($config));
    }

    public function testTheListOfUntracedCommandsIsReplacedNotExtended(): void
    {
        $first = ['app_name' => 'my-app', 'console' => ['untraced_commands' => ['app:one']]];
        $second = ['console' => ['untraced_commands' => ['app:two']]];

        self::assertSame(['app:two'], $this->untracedCommands($this->process($first, $second)));
    }

    public function testTheListOfUntracedCommandsCanBeEmpty(): void
    {
        $config = ['app_name' => 'my-app', 'console' => ['untraced_commands' => []]];

        self::assertSame([], $this->untracedCommands($this->process($config)));
    }

    public function testAnEmptyValueOfTheListOfUntracedCommandsLeavesNoCommandOut(): void
    {
        // `untraced_commands: ~` in YAML
        $config = ['app_name' => 'my-app', 'console' => ['untraced_commands' => null]];

        self::assertSame([], $this->untracedCommands($this->process($config)));
    }

    public static function invalidConfigProvider(): Generator
    {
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
        yield 'untraced_commands that is not a list' => [
            'config' => ['app_name' => 'my-app', 'console' => ['untraced_commands' => 'cache:*']],
            'expectedMessage' => 'Invalid type for path "keboola_open_telemetry.console.untraced_commands"',
        ];
        foreach (['an int' => 123, 'a bool' => true, 'a float' => 1.5] as $case => $value) {
            yield 'untraced_commands with ' . $case => [
                'config' => ['app_name' => 'my-app', 'console' => ['untraced_commands' => [$value]]],
                'expectedMessage' => 'untraced_commands must hold strings',
            ];
        }
        yield 'untraced_commands with an empty pattern' => [
            'config' => ['app_name' => 'my-app', 'console' => ['untraced_commands' => ['']]],
            'expectedMessage' => 'keboola_open_telemetry.console.untraced_commands',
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

    /**
     * @param array<mixed> $config
     * @return mixed
     */
    private function untracedCommands(array $config): mixed
    {
        $console = $config['console'];
        assert(is_array($console));

        return $console['untraced_commands'];
    }
}
