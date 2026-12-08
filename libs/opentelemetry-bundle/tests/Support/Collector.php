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
     *     kind: string,
     *     parent: string,
     *     scope: string,
     *     traceId: string,
     *     spanId: string,
     *     parentSpanId: string,
     *     traceState: string,
     *     endTime: int,
     *     status: array{code?: string, message?: string},
     *     attributes: array<string, mixed>,
     *     events: list<array<string, mixed>>,
     *     resource: array<string, mixed>,
     *     eventNames: list<string>,
     *     links: list<array<string, mixed>>,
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
            array_push($spans, ...self::decode($request));
        }

        return $spans;
    }

    /**
     * @return list<array{
     *     name: string,
     *     kind: string,
     *     parent: string,
     *     scope: string,
     *     traceId: string,
     *     spanId: string,
     *     parentSpanId: string,
     *     traceState: string,
     *     endTime: int,
     *     status: array{code?: string, message?: string},
     *     attributes: array<string, mixed>,
     *     events: list<array<string, mixed>>,
     *     resource: array<string, mixed>,
     *     eventNames: list<string>,
     *     links: list<array<string, mixed>>,
     * }>
     */
    public static function decode(ExportTraceServiceRequest $request): array
    {
        /** @var array{resourceSpans?: list<array{
         *     resource?: array{attributes?: list<array{key: string, value: array<string, mixed>}>},
         *     scopeSpans: list<array{scope: array{name: string}, spans: list<array<string, mixed>>}>,
         * }>} $data
         */
        $data = json_decode($request->serializeToJsonString(), true, 512, JSON_THROW_ON_ERROR);
        $spans = [];
        foreach ($data['resourceSpans'] ?? [] as $resourceSpans) {
            $resource = self::attributes($resourceSpans['resource']['attributes'] ?? []);
            foreach ($resourceSpans['scopeSpans'] as $scopeSpans) {
                foreach ($scopeSpans['spans'] as $span) {
                    /** @var array{
                     *     events?: list<array{name: string}>,
                     *     links?: list<array{attributes?: list<array{key: string, value: array<string, mixed>}>}>,
                     * } $span
                     */
                    $spans[] = self::normalize($scopeSpans['scope']['name'], $span) + [
                        'resource' => $resource,
                        'eventNames' => array_column($span['events'] ?? [], 'name'),
                        'links' => array_map(
                            static fn(array $link): array => self::attributes($link['attributes'] ?? []),
                            $span['links'] ?? [],
                        ),
                    ];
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
     *     kind: string,
     *     parent: string,
     *     scope: string,
     *     traceId: string,
     *     spanId: string,
     *     parentSpanId: string,
     *     traceState: string,
     *     endTime: int,
     *     status: array{code?: string, message?: string},
     *     attributes: array<string, mixed>,
     *     events: list<array<string, mixed>>,
     * }
     */
    private static function normalize(string $scope, array $span): array
    {
        /** @var array{name: string, kind: string, traceId: string, spanId: string, parentSpanId?: string, traceState?: string, endTimeUnixNano?: string, status?: array{code?: string, message?: string}, attributes?: list<array{key: string, value: array<string, mixed>}>, events?: list<array{attributes?: list<array{key: string, value: array<string, mixed>}>}>} $span */
        return [
            'name' => $span['name'],
            'kind' => $span['kind'],
            'parent' => $span['parentSpanId'] ?? '',
            'scope' => $scope,
            // base64, as protobuf renders bytes in JSON
            'traceId' => $span['traceId'],
            'spanId' => $span['spanId'],
            'parentSpanId' => $span['parentSpanId'] ?? '',
            'traceState' => $span['traceState'] ?? '',
            'endTime' => (int) ($span['endTimeUnixNano'] ?? 0),
            'status' => $span['status'] ?? [],
            'attributes' => self::attributes($span['attributes'] ?? []),
            'events' => array_map(
                static fn(array $event): array => self::attributes($event['attributes'] ?? []),
                $span['events'] ?? [],
            ),
        ];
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
