<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Export;

use Keboola\OpenTelemetryBundle\Redaction\RedactionAreas;
use Keboola\OpenTelemetryBundle\Redaction\ResourceRedactor;
use Keboola\OpenTelemetryBundle\Redaction\SpanRedactor;
use Keboola\OpenTelemetryBundle\Redaction\TraceStateRedactor;
use OpenTelemetry\API\Trace\SpanContextInterface;
use OpenTelemetry\API\Trace\StatusCode;
use OpenTelemetry\SDK\Common\Attribute\Attributes;
use OpenTelemetry\SDK\Common\Attribute\AttributesInterface;
use OpenTelemetry\SDK\Common\Instrumentation\InstrumentationScopeInterface;
use OpenTelemetry\SDK\Resource\ResourceInfo;
use OpenTelemetry\SDK\Trace\Event;
use OpenTelemetry\SDK\Trace\EventInterface;
use OpenTelemetry\SDK\Trace\Link;
use OpenTelemetry\SDK\Trace\LinkInterface;
use OpenTelemetry\SDK\Trace\SpanDataInterface;
use OpenTelemetry\SDK\Trace\StatusData;
use OpenTelemetry\SDK\Trace\StatusDataInterface;

/**
 * A copy of a finished span without secrets in its name, status, attributes, events, links, trace states and
 * resource.
 *
 * Everything that is redacted is computed in the constructor, so a failure happens there and not while the
 * span is being serialized.
 *
 * @internal
 */
class RedactedSpanData implements SpanDataInterface
{
    private readonly string $name;
    private readonly ResourceInfo $resource;
    private readonly StatusDataInterface $status;
    private readonly SpanContextInterface $context;
    private readonly SpanContextInterface $parentContext;
    // @phpstan-ignore missingType.iterableValue (the SDK interface declares no value type)
    private readonly AttributesInterface $attributes;
    /** @var list<EventInterface> */
    private readonly array $events;
    /** @var list<LinkInterface> */
    private readonly array $links;

    public function __construct(
        private readonly SpanDataInterface $span,
        ResourceRedactor $resourceRedactor,
        RedactionAreas $areas,
    ) {
        $this->resource = $resourceRedactor->redact($span->getResource());

        $redactor = SpanRedactor::forSpan($span, $areas);

        // protobuf refuses the whole batch for one text that is not UTF-8
        $this->name = mb_scrub($redactor->name($span->getName()), 'UTF-8');
        $this->context = TraceStateRedactor::redact($span->getContext(), $areas);
        $this->parentContext = TraceStateRedactor::redact($span->getParentContext(), $areas);

        /** @var StatusCode::STATUS_* $statusCode */
        $statusCode = $span->getStatus()->getCode();
        $this->status = new StatusData(
            $statusCode,
            mb_scrub($redactor->statusDescription($span->getStatus()->getDescription()), 'UTF-8'),
        );

        $this->attributes = $this->redact($redactor, $span->getAttributes());

        $events = [];
        foreach ($span->getEvents() as $event) {
            $events[] = new Event(
                mb_scrub($redactor->name($event->getName()), 'UTF-8'),
                $event->getEpochNanos(),
                $this->redact($redactor, $event->getAttributes()),
            );
        }
        $this->events = $events;

        $links = [];
        foreach ($span->getLinks() as $link) {
            $links[] = new Link(
                TraceStateRedactor::redact($link->getSpanContext(), $areas),
                $this->redact($redactor, $link->getAttributes()),
            );
        }
        $this->links = $links;
    }

    public function getName(): string
    {
        return $this->name;
    }

    public function getKind(): int
    {
        return $this->span->getKind();
    }

    public function getContext(): SpanContextInterface
    {
        return $this->context;
    }

    public function getParentContext(): SpanContextInterface
    {
        return $this->parentContext;
    }

    public function getTraceId(): string
    {
        return $this->span->getTraceId();
    }

    public function getSpanId(): string
    {
        return $this->span->getSpanId();
    }

    public function getParentSpanId(): string
    {
        return $this->span->getParentSpanId();
    }

    public function getStatus(): StatusDataInterface
    {
        return $this->status;
    }

    public function getStartEpochNanos(): int
    {
        return $this->span->getStartEpochNanos();
    }

    // @phpstan-ignore missingType.iterableValue (the SDK interface declares no value type)
    public function getAttributes(): AttributesInterface
    {
        return $this->attributes;
    }

    public function getEvents(): array
    {
        return $this->events;
    }

    public function getLinks(): array
    {
        return $this->links;
    }

    public function getEndEpochNanos(): int
    {
        return $this->span->getEndEpochNanos();
    }

    public function hasEnded(): bool
    {
        return $this->span->hasEnded();
    }

    public function getInstrumentationScope(): InstrumentationScopeInterface
    {
        return $this->span->getInstrumentationScope();
    }

    public function getResource(): ResourceInfo
    {
        return $this->resource;
    }

    public function getTotalDroppedEvents(): int
    {
        return $this->span->getTotalDroppedEvents();
    }

    public function getTotalDroppedLinks(): int
    {
        return $this->span->getTotalDroppedLinks();
    }

    // @phpstan-ignore missingType.iterableValue, missingType.iterableValue (the SDK interface declares no value type)
    private function redact(SpanRedactor $redactor, AttributesInterface $attributes): AttributesInterface
    {
        // The attributes were limited when they were recorded: the dropped count is carried over as it is.
        return new Attributes($redactor->attributes($attributes), $attributes->getDroppedAttributesCount());
    }
}
