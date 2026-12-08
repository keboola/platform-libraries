<?php

declare(strict_types=1);

// Exports three times to a collector that does not answer, with breaker settings that a .env file sets after Composer
// has loaded the package. Argument: the autoloader.
require $argv[1];

use Keboola\OpenTelemetryBundle\Export\OtlpSpanExporterFactory;
use Keboola\OpenTelemetryBundle\Tests\Support\SpanRecorder;
use Symfony\Component\Dotenv\Dotenv;

$file = sys_get_temp_dir() . '/late-settings-' . bin2hex(random_bytes(6)) . '.env';
file_put_contents($file, str_replace('\n', "\n", (string) getenv('DOTENV_LINES')) . "\n");
(new Dotenv())->load($file);
unlink($file);

$recorder = new SpanRecorder();
$recorder->span('work')->startSpan()->end();
$exporter = (new OtlpSpanExporterFactory())->create();
$exporter->export($recorder->finishedSpans())->await();
$exporter->export($recorder->finishedSpans())->await();
$exporter->export($recorder->finishedSpans())->await();
echo 'done';
