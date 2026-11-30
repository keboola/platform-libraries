# syntax=docker/dockerfile:1.3

ARG PHP_VERSION=8.2
ARG ROADRUNNER_VERSION=3.2.0

FROM ghcr.io/roadrunner-server/roadrunner:${ROADRUNNER_VERSION} AS roadrunner

FROM php:${PHP_VERSION}-cli-bookworm AS unit

ENV COMPOSER_FLAGS="--prefer-dist --no-interaction"
ENV COMPOSER_ALLOW_SUPERUSER=1

RUN apt update -q \
 && apt install -y --no-install-recommends git zip unzip libzip4 libzip-dev zlib1g-dev \
 && docker-php-ext-install zip \
 && apt-get remove --autoremove -y libzip-dev zlib1g-dev \
 && rm -rf /var/lib/apt/lists/*

RUN pecl install opentelemetry-1.5.0 \
 && docker-php-ext-enable opentelemetry

RUN echo 'memory_limit = -1' > /usr/local/etc/php/conf.d/memory-limit.ini

RUN git config --global --add safe.directory /code

RUN curl -sS https://getcomposer.org/installer | php -- --install-dir=/usr/local/bin/ --filename=composer \
 && composer global config allow-plugins.symfony/flex true \
 && composer global require --no-progress --no-scripts --no-plugins symfony/flex

WORKDIR /code/libs/opentelemetry-bundle

FROM unit AS integration

RUN docker-php-ext-install pcntl pdo_mysql \
 && pecl install protobuf-5.36.2 apcu-5.1.28 \
 && docker-php-ext-enable protobuf apcu

RUN echo 'apc.enable_cli = 1' > /usr/local/etc/php/conf.d/apcu-cli.ini

COPY --from=roadrunner /usr/bin/rr /usr/local/bin/rr
