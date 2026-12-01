<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Support\Messenger;

use RuntimeException;
use Symfony\Component\Messenger\Handler\Acknowledger;
use Symfony\Component\Messenger\Handler\BatchHandlerInterface;
use Symfony\Component\Messenger\Handler\BatchHandlerTrait;
use Throwable;

/**
 * Handles messages three at a time. A message whose text holds "fail-once" fails the first time.
 */
class BatchedHandler implements BatchHandlerInterface
{
    use BatchHandlerTrait;

    /** @var array<string, true> */
    private array $failed = [];

    public function __construct(private readonly Probe $probe)
    {
    }

    public function __invoke(Batched $message, ?Acknowledger $ack = null): mixed
    {
        return $this->handle($message, $ack);
    }

    /**
     * @param list<array{0: Batched, 1: Acknowledger}> $jobs
     */
    protected function process(array $jobs): void
    {
        foreach ($jobs as [$message, $ack]) {
            $this->probe->record($message->text);
            if (str_contains($message->text, 'fail-once') && !isset($this->failed[$message->text])) {
                $this->failed[$message->text] = true;
                $ack->nack(new RuntimeException('Failed on purpose'));

                continue;
            }
            $ack->ack(true);
        }
    }

    protected function getBatchSize(): int
    {
        return 3;
    }
}
