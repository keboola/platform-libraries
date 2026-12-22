<?php

declare(strict_types=1);

namespace Keboola\ApiClientBase;

use Closure;
use GuzzleHttp\Client as GuzzleClient;
use GuzzleHttp\Exception\GuzzleException;
use GuzzleHttp\Exception\RequestException;
use GuzzleHttp\HandlerStack;
use GuzzleHttp\MessageFormatter;
use GuzzleHttp\Middleware;
use GuzzleHttp\Promise\Create;
use GuzzleHttp\Promise\PromiseInterface;
use GuzzleHttp\Psr7\Uri;
use GuzzleHttp\Psr7\UriComparator;
use GuzzleHttp\Psr7\UriResolver;
use JsonException;
use Keboola\ApiClientBase\Auth\RequestAuthenticatorInterface;
use Keboola\ApiClientBase\Exception\ClientException;
use Psr\Http\Message\RequestInterface;
use Psr\Http\Message\ResponseInterface;
use Psr\Log\LogLevel;
use Psr\Log\NullLogger;
use Throwable;

class ApiClient
{
    private readonly GuzzleClient $httpClient;
    private readonly ErrorMessageResolverInterface $errorMessageResolver;

    /** @var class-string<ClientException> */
    private readonly string $exceptionClass;

    /**
     * @param non-empty-string|null $baseUrl
     * @param list<int> $retryableStatusCodes Deprecated, use $retryableResponse. Non-5xx status codes to also
     *     retry (e.g. [429]).
     * @param class-string<ClientException> $exceptionClass Exception class thrown on failure; a
     *     ClientException subclass lets callers identify the failing service. It is instantiated
     *     inline at each throw site so the exception originates there (clean stack trace). A
     *     subclass that wants richer construction does it in its own constructor, which receives
     *     ($message, $code, $previous, $statusCode, $responseBody).
     * @param ?Closure(ResponseInterface): ?bool $retryableResponse Decides whether a failed response (status >= 400)
     *     is retried: true retries it, false does not (e.g. a 5xx the service marks as permanent), null leaves
     *     it to the status-code rules. A response below 400 is never retried and never reaches it. A callback
     *     that throws counts as null. Return true only for requests that are safe to repeat.
     */
    public function __construct(
        ?string $baseUrl,
        RequestAuthenticatorInterface $authenticator,
        ?ApiClientOptions $options = null,
        ?ErrorMessageResolverInterface $errorMessageResolver = null,
        array $retryableStatusCodes = [],
        string $exceptionClass = ClientException::class,
        ?Closure $retryableResponse = null,
    ) {
        $options ??= new ApiClientOptions();
        $this->errorMessageResolver = $errorMessageResolver ?? new DefaultErrorMessageResolver();
        $this->exceptionClass = $exceptionClass;
        $logger = $options->logger ?? new NullLogger();

        // A copy: middleware pushed on the caller's stack would run for every client built on it,
        // mixing their credentials.
        $stack = $options->requestHandler instanceof HandlerStack
            ? clone $options->requestHandler
            : HandlerStack::create($options->requestHandler);

        // Push order matters: Guzzle resolves the stack so the FIRST-pushed
        // middleware is OUTERMOST. Push retry before auth so auth sits INSIDE
        // the retry loop and re-executes on every attempt — this lets
        // file-/token-backed authenticators (e.g. the projected SA token) be
        // re-resolved per retry.
        if ($options->backoffMaxTries > 0) {
            $stack->push(Middleware::retry(new RetryDecider(
                $options->backoffMaxTries,
                $logger,
                $retryableStatusCodes,
                $retryableResponse,
            )));
        }

        // Apply auth as a middleware that turns a thrown authenticator error into a rejected
        // promise (rather than letting it escape the stack synchronously). This way an
        // authenticator failure — e.g. a projected SA token momentarily unreadable during
        // rotation — flows through the retry middleware above and the normal error handling
        // below (surfacing as ClientException), instead of bypassing both.
        //
        // The authenticator runs INSIDE Guzzle's redirect middleware, so on a 3xx it would be
        // re-invoked for the redirect target and re-attach the credential header even when
        // Guzzle stripped it as cross-origin. Attach credentials only when the request is
        // same-origin with the configured base URI, so a redirect to another host/scheme/port
        // never receives the token.
        $baseUri = $baseUrl === null ? null : new Uri(rtrim($baseUrl, '/') . '/');
        $stack->push(
            /**
             * @param callable(RequestInterface, array<string, mixed>): PromiseInterface $handler
             * @return callable(RequestInterface, array<string, mixed>): PromiseInterface
             */
            static function (callable $handler) use ($authenticator, $baseUri): callable {
                return static function (
                    RequestInterface $request,
                    array $options,
                ) use (
                    $handler,
                    $authenticator,
                    $baseUri,
                ): PromiseInterface {
                    if ($baseUri !== null
                        && UriComparator::isCrossOrigin(UriResolver::resolve($baseUri, $request->getUri()), $baseUri)
                    ) {
                        // Cross-origin request (e.g. a redirect target): never attach credentials.
                        return $handler($request, $options);
                    }

                    try {
                        $request = $authenticator($request);
                    } catch (Throwable $e) {
                        return Create::rejectionFor($e);
                    }

                    return $handler($request, $options);
                };
            },
            'auth',
        );

        $stack->push(Middleware::log(
            $logger,
            new MessageFormatter('{method} {uri} : {code} {res_header_Content-Length}'),
            LogLevel::DEBUG,
        ));

        $this->httpClient = new GuzzleClient([
            'base_uri' => $baseUrl === null ? null : rtrim($baseUrl, '/') . '/',
            'handler' => $stack,
            'headers' => [
                'User-Agent' => $options->userAgent,
            ],
            'connect_timeout' => $options->connectTimeout,
            'timeout' => $options->requestTimeout,
        ]);
    }

    /**
     * @param array<string, mixed> $options
     */
    public function sendRequest(RequestInterface $request, array $options = []): ResponseInterface
    {
        try {
            return $this->httpClient->send($request, $options);
        } catch (RequestException $e) {
            throw $this->processRequestException($e);
        } catch (GuzzleException $e) {
            throw new $this->exceptionClass($e->getMessage(), 0, $e, null, null);
        } catch (Throwable $e) {
            // Non-Guzzle failure bubbling out of the handler stack — e.g. an authenticator
            // that could not produce credentials (after retries are exhausted).
            throw new $this->exceptionClass(trim($e->getMessage()), 0, $e, null, null);
        }
    }

    /**
     * @template T of ResponseModelInterface
     * @param class-string<T> $responseClass
     * @param array<string, mixed> $options
     * @return ($isList is true ? list<T> : T)
     */
    public function sendRequestAndMapResponse(
        RequestInterface $request,
        string $responseClass,
        array $options = [],
        bool $isList = false,
    ) {
        $response = $this->sendRequest($request, $options);
        $body = $response->getBody()->getContents();

        try {
            $data = Json::decodeArray($body);
        } catch (JsonException $e) {
            throw new $this->exceptionClass(
                'Response is not valid JSON: ' . $e->getMessage(),
                0,
                $e,
                $response->getStatusCode(),
                $body,
            );
        }

        try {
            if ($isList) {
                /** @var list<array<string, mixed>> $data */
                return array_values(array_map(
                    static fn(array $item): mixed => $responseClass::fromResponseData($item),
                    $data,
                ));
            }
            return $responseClass::fromResponseData($data);
        } catch (Throwable $e) {
            throw new $this->exceptionClass(
                'Failed to map response data: ' . $e->getMessage(),
                0,
                $e,
                $response->getStatusCode(),
                $body,
            );
        }
    }

    private function processRequestException(RequestException $e): ClientException
    {
        $response = $e->getResponse();
        if ($response === null) {
            return new $this->exceptionClass(trim($e->getMessage()), 0, $e, null, null);
        }

        $statusCode = $response->getStatusCode();
        $body = (string) $response->getBody();

        $message = ($this->errorMessageResolver)($body, $statusCode);
        return new $this->exceptionClass($message ?? trim($e->getMessage()), $statusCode, $e, $statusCode, $body);
    }
}
