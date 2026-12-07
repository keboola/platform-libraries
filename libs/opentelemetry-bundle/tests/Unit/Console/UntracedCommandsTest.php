<?php

declare(strict_types=1);

namespace Keboola\OpenTelemetryBundle\Tests\Unit\Console;

use Keboola\OpenTelemetryBundle\Console\UntracedCommands;
use PHPUnit\Framework\TestCase;

class UntracedCommandsTest extends TestCase
{
    protected function setUp(): void
    {
        parent::setUp();

        UntracedCommands::reset();
    }

    protected function tearDown(): void
    {
        UntracedCommands::reset();

        parent::tearDown();
    }

    public function testCoversWhatEndedWhileACommandRan(): void
    {
        UntracedCommands::started(100);
        self::assertTrue(UntracedCommands::covers(150), 'while the command runs');
        UntracedCommands::ended(200);

        self::assertTrue(UntracedCommands::covers(100));
        self::assertTrue(UntracedCommands::covers(150), 'exported after the command ended');
        self::assertTrue(UntracedCommands::covers(200));
        self::assertFalse(UntracedCommands::covers(99), 'before the command');
        self::assertFalse(UntracedCommands::covers(201), 'after the command');
    }

    public function testACommandInsideAnotherOneKeepsTheWindowOpen(): void
    {
        UntracedCommands::started(100);
        UntracedCommands::started(120);
        UntracedCommands::ended(140);

        self::assertTrue(UntracedCommands::covers(150), 'the outer command still runs');

        UntracedCommands::ended(160);

        self::assertTrue(UntracedCommands::covers(150));
        self::assertFalse(UntracedCommands::covers(161));
    }

    public function testCoversNothingBeforeACommandRan(): void
    {
        self::assertFalse(UntracedCommands::covers(1));
    }

    public function testEachRunHasItsOwnWindow(): void
    {
        UntracedCommands::started(100);
        UntracedCommands::ended(200);
        UntracedCommands::started(300);
        UntracedCommands::ended(400);

        self::assertTrue(UntracedCommands::covers(350));
        self::assertFalse(UntracedCommands::covers(250));
    }

    public function testForgetsTheRunsThatEndedBeforeATime(): void
    {
        UntracedCommands::started(100);
        UntracedCommands::ended(200);
        UntracedCommands::started(300);
        UntracedCommands::ended(400);
        UntracedCommands::started(500);

        UntracedCommands::forgetBefore(300);

        self::assertFalse(UntracedCommands::covers(150), 'a run that ended before 300');
        self::assertTrue(UntracedCommands::covers(350), 'a run that ends after 300');
        self::assertTrue(UntracedCommands::covers(600), 'a run that is open');
    }

    public function testForgettingKeepsTheOpenRunPaired(): void
    {
        UntracedCommands::started(100);
        UntracedCommands::forgetBefore(1000);
        UntracedCommands::ended(200);

        self::assertTrue(UntracedCommands::covers(150));
        self::assertFalse(UntracedCommands::covers(201));
    }

    public function testClosesTheOpenRunAtShutdown(): void
    {
        UntracedCommands::started(100);
        UntracedCommands::started(120);

        UntracedCommands::closeAll(300);

        self::assertTrue(UntracedCommands::covers(300));
        self::assertFalse(UntracedCommands::covers(301));
        UntracedCommands::closeAll(400);
        self::assertFalse(UntracedCommands::covers(350), 'a second call changes nothing');
    }
}
