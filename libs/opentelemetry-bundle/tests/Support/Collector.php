<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support;

use Opentelemetry\Proto\Collector\Trace\V1\ExportTraceServiceRequest;
use Symfony\Component\Filesystem\Filesystem;

/**
 * An OTLP/HTTP receiver in a PHP built-in web server. It stores every request it gets.
 */
class Collector
{
    private WebServer $server;
    private string $directory;

    public function __construct()
    {
        $this->directory = sys_get_temp_dir() . '/collector-' . bin2hex(random_bytes(6));
        (new Filesystem())->mkdir($this->directory);
        $this->server = new WebServer(
            __DIR__ . '/collector-router.php',
            ['COLLECTOR_DIRECTORY' => $this->directory],
        );
    }

    public function __destruct()
    {
        (new Filesystem())->remove([$this->directory, $this->directory . '.stalled']);
    }

    /**
     * From now on the collector stores a request and answers only after 2 s.
     */
    public function stall(): void
    {
        (new Filesystem())->touch($this->directory . '.stalled');
    }

    public function url(): string
    {
        return $this->server->url();
    }

    public function directory(): string
    {
        return $this->directory;
    }

    /**
     * @return list<string> the paths of the received requests, in order
     */
    public function requestPaths(): array
    {
        return array_map(
            static fn(string $file): string => '/' . str_replace('_', '/', explode('-', basename($file), 2)[1]),
            $this->requestFiles(),
        );
    }

    /**
     * @return list<array{
     *     name: string,
     *     scope: string,
     *     traceId: string,
     *     spanId: string,
     *     parentSpanId: string,
     *     status: array{code?: string, message?: string},
     *     attributes: array<string, mixed>,
     *     events: list<array<string, mixed>>,
     *     kind: string,
     * }>
     */
    public function spans(): array
    {
        $spans = [];
        foreach ($this->requestFiles() as $file) {
            if (!str_ends_with($file, 'v1_traces')) {
                continue;
            }
            $request = new ExportTraceServiceRequest();
            $request->mergeFromString((string) file_get_contents($file));
            /** @var array{resourceSpans?: list<array{scopeSpans: list<array{
             *     scope: array{name: string},
             *     spans: list<array<string, mixed>>,
             * }>}>} $data
             */
            $data = json_decode($request->serializeToJsonString(), true, 512, JSON_THROW_ON_ERROR);
            foreach ($data['resourceSpans'] ?? [] as $resourceSpans) {
                foreach ($resourceSpans['scopeSpans'] as $scopeSpans) {
                    foreach ($scopeSpans['spans'] as $span) {
                        $spans[] = self::normalize($scopeSpans['scope']['name'], $span);
                    }
                }
            }
        }

        return $spans;
    }

    /**
     * @return list<string>
     */
    public function spanNames(): array
    {
        return array_column($this->spans(), 'name');
    }

    public function payload(): string
    {
        return implode('', array_map(
            static fn(string $file): string => (string) file_get_contents($file),
            $this->requestFiles(),
        ));
    }

    /**
     * @return list<string>
     */
    private function requestFiles(): array
    {
        $files = glob($this->directory . '/*') ?: [];
        sort($files);

        return $files;
    }

    /**
     * @param array<string, mixed> $span
     * @return array{
     *     name: string,
     *     scope: string,
     *     traceId: string,
     *     spanId: string,
     *     parentSpanId: string,
     *     status: array{code?: string, message?: string},
     *     attributes: array<string, mixed>,
     *     events: list<array<string, mixed>>,
     *     kind: string,
     * }
     */
    private static function normalize(string $scope, array $span): array
    {
        /** @var array{name: string, traceId: string, spanId: string, parentSpanId?: string, status?: array{code?: string, message?: string}, attributes?: list<array{key: string, value: array<string, mixed>}>, events?: list<array{attributes?: list<array{key: string, value: array<string, mixed>}>}>} $span */
        return [
            'name' => $span['name'],
            'scope' => $scope,
            // base64, as protobuf renders bytes in JSON
            'traceId' => $span['traceId'],
            'spanId' => $span['spanId'],
            'parentSpanId' => $span['parentSpanId'] ?? '',
            'status' => $span['status'] ?? [],
            'attributes' => self::attributes($span['attributes'] ?? []),
            'events' => array_map(
                static fn(array $event): array => self::attributes($event['attributes'] ?? []),
                $span['events'] ?? [],
            ),
            'kind' => self::kind($span),
        ];
    }

    /**
     * @param array<mixed> $span
     */
    private static function kind(array $span): string
    {
        return is_string($span['kind'] ?? null) ? $span['kind'] : '';
    }

    /**
     * @param list<array{key: string, value: array<string, mixed>}> $attributes
     * @return array<string, mixed>
     */
    private static function attributes(array $attributes): array
    {
        $values = [];
        foreach ($attributes as $attribute) {
            $values[$attribute['key']] = reset($attribute['value']);
        }

        return $values;
    }
}
