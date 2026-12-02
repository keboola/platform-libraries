<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Log;

use Monolog\Formatter\JsonFormatter;
use Monolog\Handler\FormattableHandlerInterface;
use Monolog\Handler\HandlerInterface;

/**
 * Runs the configurator that the handler had, then wraps the formatter of the handler when it is a JsonFormatter.
 * The wrapping is the last step, so the configurator of MonologBundle still sees the formatter that it configures.
 *
 * @internal
 */
class TraceContextFormatterConfigurator
{
    /** @var (callable(HandlerInterface): void)|null */
    private $original;

    /**
     * @param (callable(HandlerInterface): void)|null $original
     */
    public function __construct(?callable $original = null)
    {
        $this->original = $original;
    }

    public function __invoke(HandlerInterface $handler): void
    {
        if ($this->original !== null) {
            ($this->original)($handler);
        }

        if (!$handler instanceof FormattableHandlerInterface) {
            return;
        }

        $formatter = $handler->getFormatter();
        if ($formatter instanceof JsonFormatter) {
            $handler->setFormatter(new TraceContextFormatter($formatter));
        }
    }
}
