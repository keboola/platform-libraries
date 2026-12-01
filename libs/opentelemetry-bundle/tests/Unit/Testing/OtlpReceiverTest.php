<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Testing;

use Keboola\OpenTelemetryBundle\Testing\OtlpReceiver;
use PHPUnit\Framework\TestCase;
use RuntimeException;

class OtlpReceiverTest extends TestCase
{
    public function testRefusesAPortThatAnotherServerHolds(): void
    {
        // as when another test takes the free port before this server binds it
        $other = new OtlpReceiver();
        $address = substr($other->url(), strlen('http://'));

        try {
            new OtlpReceiver($address);
            self::fail('The receiver took the port');
        } catch (RuntimeException $e) {
            self::assertSame('Another server listens on ' . $address, $e->getMessage());
        }

        // nothing is left to bind the port when the other server ends
        self::assertSame(1, self::serversOn($address));
        unset($other);
        self::assertSame(0, self::serversOn($address));
    }

    private static function serversOn(string $address): int
    {
        $servers = 0;
        foreach (glob('/proc/[0-9]*/cmdline') ?: [] as $file) {
            // a process can end while the files are read
            $arguments = explode("\0", (string) @file_get_contents($file));
            if (($arguments[1] ?? '') === '-S' && ($arguments[2] ?? '') === $address) {
                $servers++;
            }
        }

        return $servers;
    }
}
