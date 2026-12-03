<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Redaction;

use OpenTelemetry\API\Trace\SpanKind;
use OpenTelemetry\SDK\Trace\SpanDataInterface;

/**
 * Applies the rules of record 0027 to the texts of one span. Which rules apply depends on the span and on the
 * areas that are on (record 0035). The value of a rule whose area is off is a text like any other.
 *
 * @internal
 */
class SpanRedactor
{
    private const PDO_SCOPE = 'io.opentelemetry.contrib.php.pdo';

    private const URL_ATTRIBUTES = ['url.full', 'http.url', 'url.original'];
    private const REMOVED_CLIENT_ATTRIBUTES = ['url.path', 'url.query', 'url.fragment', 'http.target'];
    private const STATEMENT_ATTRIBUTES = ['db.query.text', 'db.statement'];
    private const ERROR_ATTRIBUTES = ['exception.message', 'exception.stacktrace'];
    private const HEADER_PREFIXES = ['http.request.header.', 'http.response.header.'];
    private const SECRET_HEADER_FRAGMENTS = [
        'apikey', 'auth', 'cookie', 'credential', 'jwt', 'passw', 'pwd', 'secret', 'signature', 'token',
    ];

    private function __construct(
        private readonly bool $isClient,
        private readonly bool $isDatabaseClient,
        private readonly bool $hasOwnRequestUrl,
        private readonly ?string $databaseSystem,
        private readonly RedactionAreas $areas,
    ) {
    }

    public static function forSpan(SpanDataInterface $span, RedactionAreas $areas): self
    {
        $kind = $span->getKind();
        $system = $span->getAttributes()->get('db.system.name') ?? $span->getAttributes()->get('db.system');
        $isClient = $kind === SpanKind::KIND_CLIENT;

        return new self(
            $isClient,
            $isClient && (
                $span->getInstrumentationScope()->getName() === self::PDO_SCOPE
                || $span->getAttributes()->has('db.system.name')
            ),
            in_array($kind, [SpanKind::KIND_SERVER, SpanKind::KIND_INTERNAL, SpanKind::KIND_CONSUMER], true),
            is_string($system) ? $system : null,
            $areas,
        );
    }

    public function name(string $name): string
    {
        return $this->text($name);
    }

    public function statusDescription(string $description): string
    {
        if ($description === '') {
            return '';
        }
        if ($this->hidesErrors()) {
            return Placeholder::VALUE;
        }

        return $this->errorText($description);
    }

    /**
     * @param iterable<array-key, mixed> $attributes
     * @return array<non-empty-string, mixed>
     */
    public function attributes(iterable $attributes): array
    {
        $redacted = [];
        foreach ($attributes as $key => $value) {
            $key = (string) $key;
            if ($key === '' || ($this->reducesClientUrls() && in_array($key, self::REMOVED_CLIENT_ATTRIBUTES, true))) {
                continue;
            }
            $redacted[$key] = $this->attribute($key, $value);
        }

        return $redacted;
    }

    private function attribute(string $key, mixed $value): mixed
    {
        if (is_array($value)) {
            return array_map(fn(mixed $item): mixed => $this->attribute($key, $item), $value);
        }
        // bound values of a statement, which an instrumentation records only when asked to
        if ($this->areas->has(RedactionAreas::SQL) && str_starts_with($key, 'db.query.parameter.')) {
            return Placeholder::VALUE;
        }
        if ($this->areas->has(RedactionAreas::HEADER) && $this->isSecretHeader($key)) {
            return Placeholder::VALUE;
        }
        if (!is_string($value)) {
            return $value === null || is_scalar($value) ? $value : Placeholder::VALUE;
        }

        if ($this->areas->has(RedactionAreas::SQL) && in_array($key, self::STATEMENT_ATTRIBUTES, true)) {
            return $this->tokens(SqlRedactor::redact($value, $this->databaseSystem));
        }
        if ($this->reducesClientUrls() && in_array($key, self::URL_ATTRIBUTES, true)) {
            return $this->tokens(UrlRedactor::toOrigin($value));
        }
        if ($this->hasOwnRequestUrl && $this->areas->has(RedactionAreas::URL)) {
            if ($key === 'url.query') {
                return $this->tokens(UrlRedactor::redactQuery($value));
            }
            if ($key === 'http.target' || in_array($key, self::URL_ATTRIBUTES, true)) {
                return $this->tokens(UrlRedactor::redactRequestUrl($value));
            }
        }
        if (in_array($key, self::ERROR_ATTRIBUTES, true)) {
            if (!$this->hidesErrors()) {
                return $this->errorText($value);
            }

            return $key === 'exception.message'
                ? Placeholder::VALUE
                : $this->text(StackTraceRedactor::removeMessages($value));
        }

        return $this->text($value);
    }

    private function errorText(string $text): string
    {
        if ($this->areas->has(RedactionAreas::SQL)) {
            $text = DatabaseErrorRedactor::redactEchoes($text);
            if ($this->isDatabaseClient) {
                $text = DatabaseErrorRedactor::redactQuotedValues($text);
            }
        }

        return $this->text($text);
    }

    private function text(string $text): string
    {
        return $this->tokens($this->areas->has(RedactionAreas::URL) ? UrlRedactor::redactInText($text) : $text);
    }

    private function tokens(string $text): string
    {
        return $this->areas->has(RedactionAreas::TOKEN) ? TokenRedactor::redact($text) : $text;
    }

    private function reducesClientUrls(): bool
    {
        return $this->isClient && $this->areas->has(RedactionAreas::URL);
    }

    /**
     * Every client span that is not a database one is treated as an HTTP client.
     */
    private function hidesErrors(): bool
    {
        return $this->isClient && !$this->isDatabaseClient && $this->areas->has(RedactionAreas::ERROR);
    }

    private function isSecretHeader(string $key): bool
    {
        foreach (self::HEADER_PREFIXES as $prefix) {
            if (!str_starts_with($key, $prefix)) {
                continue;
            }
            $header = str_replace(['-', '_'], '', strtolower(substr($key, strlen($prefix))));
            if (SecretName::isKeyOrSession($header)) {
                return true;
            }
            foreach (self::SECRET_HEADER_FRAGMENTS as $fragment) {
                if (str_contains($header, $fragment)) {
                    return true;
                }
            }
        }

        return false;
    }
}
