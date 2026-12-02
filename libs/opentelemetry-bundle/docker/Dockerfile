# syntax=docker/dockerfile:1.3

ARG PHP_VERSION=8.2
ARG PHP_EXTENSION_INSTALLER_VERSION=2.13.4
ARG ROADRUNNER_VERSION=3.2.0
ARG FRANKENPHP_VERSION=1.14.0
# one list, so that the PHP of FrankenPHP and the one of the image get the same extensions
ARG PHP_EXTENSIONS="opentelemetry-1.5.0 protobuf-5.36.2 apcu-5.1.28 pcntl sockets pdo_mysql"

FROM ghcr.io/mlocati/php-extension-installer:${PHP_EXTENSION_INSTALLER_VERSION} AS php-extension-installer

FROM ghcr.io/roadrunner-server/roadrunner:${ROADRUNNER_VERSION} AS roadrunner

FROM php:${PHP_VERSION}-fpm-bookworm AS php-fpm

# FrankenPHP needs a thread-safe (ZTS) PHP with extensions built for it. The files to copy are listed in AGENTS.md.
FROM dunglas/frankenphp:${FRANKENPHP_VERSION}-php${PHP_VERSION}-bookworm AS frankenphp

ARG PHP_EXTENSIONS

COPY --from=php-extension-installer /usr/bin/install-php-extensions /usr/local/bin/

RUN install-php-extensions ${PHP_EXTENSIONS}

RUN mkdir -p /copy/usr/local/bin /copy/usr/local/lib/php/extensions \
 && cp -a /usr/local/bin/frankenphp /copy/usr/local/bin/ \
 && cp -a /usr/local/lib/libphp.so /usr/local/lib/libwatcher-c.so* /usr/local/lib/libbrotli*.so* /copy/usr/local/lib/ \
 && cp -a /usr/local/lib/php/extensions/no-debug-zts-* /copy/usr/local/lib/php/extensions/

# the command line and mod_php of this image share the extensions
FROM php:${PHP_VERSION}-apache-bookworm

ARG PHP_EXTENSIONS

ENV COMPOSER_FLAGS="--prefer-dist --no-interaction"
ENV COMPOSER_ALLOW_SUPERUSER=1

RUN apt update -q \
 && apt install -y --no-install-recommends git unzip \
 && rm -rf /var/lib/apt/lists/*

COPY --from=php-extension-installer /usr/bin/install-php-extensions /usr/local/bin/

# sockets: the RoadRunner packages need it, so without it `composer install` fails where they are required
RUN install-php-extensions @composer-2 ${PHP_EXTENSIONS}

# the same PHP build as that of the image, so it loads the same extensions
COPY --from=php-fpm /usr/local/sbin/php-fpm /usr/local/sbin/php-fpm

COPY --from=roadrunner /usr/bin/rr /usr/local/bin/rr

COPY --from=frankenphp /copy/ /

# fails the build without the extensions for the thread-safe PHP, or with a library that a copied file does not find
RUN ldconfig \
 && ldd /usr/local/bin/frankenphp /usr/local/lib/php/extensions/no-debug-zts-*/*.so > /tmp/ldd.txt \
 && ! grep 'not found' /tmp/ldd.txt

RUN echo 'memory_limit = -1' > /usr/local/etc/php/conf.d/memory-limit.ini \
 && echo 'apc.enable_cli = 1' > /usr/local/etc/php/conf.d/apcu-cli.ini

RUN git config --global --add safe.directory /code

RUN composer global config allow-plugins.symfony/flex true \
 && composer global require --no-progress --no-scripts --no-plugins symfony/flex

WORKDIR /code/libs/opentelemetry-bundle
