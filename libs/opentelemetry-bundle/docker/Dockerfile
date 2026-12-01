# syntax=docker/dockerfile:1.3

ARG PHP_VERSION=8.2
ARG PHP_EXTENSION_INSTALLER_VERSION=2.13.4
ARG ROADRUNNER_VERSION=3.2.0

FROM ghcr.io/mlocati/php-extension-installer:${PHP_EXTENSION_INSTALLER_VERSION} AS php-extension-installer

FROM ghcr.io/roadrunner-server/roadrunner:${ROADRUNNER_VERSION} AS roadrunner

FROM php:${PHP_VERSION}-cli-bookworm AS unit

ENV COMPOSER_FLAGS="--prefer-dist --no-interaction"
ENV COMPOSER_ALLOW_SUPERUSER=1

RUN apt update -q \
 && apt install -y --no-install-recommends git unzip \
 && rm -rf /var/lib/apt/lists/*

COPY --from=php-extension-installer /usr/bin/install-php-extensions /usr/local/bin/

RUN install-php-extensions @composer-2 opentelemetry-1.5.0 pcntl sockets

RUN echo 'memory_limit = -1' > /usr/local/etc/php/conf.d/memory-limit.ini

RUN git config --global --add safe.directory /code

RUN composer global config allow-plugins.symfony/flex true \
 && composer global require --no-progress --no-scripts --no-plugins symfony/flex

WORKDIR /code/libs/opentelemetry-bundle

FROM unit AS integration

RUN install-php-extensions pdo_mysql protobuf-5.36.2 apcu-5.1.28

RUN echo 'apc.enable_cli = 1' > /usr/local/etc/php/conf.d/apcu-cli.ini

COPY --from=roadrunner /usr/bin/rr /usr/local/bin/rr

FROM php:${PHP_VERSION}-fpm-bookworm AS php-fpm

FROM php:${PHP_VERSION}-apache-bookworm AS web

ENV COMPOSER_FLAGS="--prefer-dist --no-interaction"
ENV COMPOSER_ALLOW_SUPERUSER=1

RUN apt update -q \
 && apt install -y --no-install-recommends git unzip \
 && rm -rf /var/lib/apt/lists/*

COPY --from=php-extension-installer /usr/bin/install-php-extensions /usr/local/bin/

# sockets: the RoadRunner packages need it, so without it `composer install` fails where they are required
RUN install-php-extensions @composer-2 opentelemetry-1.5.0 protobuf-5.36.2 apcu-5.1.28 sockets pdo_mysql

# the same PHP build as that of the image, so it loads the same extensions
COPY --from=php-fpm /usr/local/sbin/php-fpm /usr/local/sbin/php-fpm

RUN echo 'memory_limit = -1' > /usr/local/etc/php/conf.d/memory-limit.ini

RUN git config --global --add safe.directory /code

RUN composer global config allow-plugins.symfony/flex true \
 && composer global require --no-progress --no-scripts --no-plugins symfony/flex

WORKDIR /code/libs/opentelemetry-bundle
