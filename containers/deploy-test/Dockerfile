# Fast production image for the custom eLabFTW fork.
# Reuses the hardened nginx + php-fpm + OpenBabel + ImageMagick + s6 runtime
# from elabftw/elabimg:edge and rebuilds only Composer dependencies and
# production frontend assets (JS/CSS/Brotli/Peggy parser/BuildInfo).
#
# Build from containers/deploy-test/:
#   docker compose up -d --build
# Or directly from the repository root:
#   docker build -t elabftw-custom:local -f containers/deploy-test/Dockerfile .

ARG ELABIMG_BASE=elabftw/elabimg:edge
ARG ELABFTW_VERSION=

###########
# BUILDER #
###########
FROM ${ELABIMG_BASE} AS builder

ARG ELABFTW_VERSION=
ENV ELABFTW_VERSION=${ELABFTW_VERSION}
ENV TMPDIR=/var/cache/elabftw/php/tmp
ENV COREPACK_HOME=/var/cache/elabftw/corepack
ENV COREPACK_ENABLE_DOWNLOAD_PROMPT=0
ENV COREPACK_VERSION=0.35.0
ENV COMPOSER_HOME=/var/cache/elabftw/composer
ENV WEBPACK_PARALLEL=2

# Install build-only tooling (discarded in final stage)
RUN apk add --no-cache \
        brotli \
        npm \
        php84-phar \
        unzip \
    && mkdir -p "$TMPDIR" "$COREPACK_HOME" "$COMPOSER_HOME" \
    && npm install -g "corepack@${COREPACK_VERSION}" \
    && corepack enable

COPY --from=composer@sha256:d301f89c4b4af25be5c735b80cac42e3caaa06c638006b10fa81ab39c4d92646 /usr/bin/composer /usr/local/bin/composer

# Start from a clean /elabftw directory so removed files from base image do not linger
RUN rm -rf /elabftw && mkdir -p /elabftw/web/assets
WORKDIR /elabftw

# 1. PHP dependencies
COPY ./composer.json ./composer.lock /elabftw/
RUN /usr/bin/php84 -d memory_limit=512M -d open_basedir='' /usr/local/bin/composer install \
    --prefer-dist --no-cache --no-progress --no-dev --no-autoloader

# 2. JS dependencies (cached unless lockfile/patches change)
COPY ./package.json ./yarn.lock ./.yarnrc.yml /elabftw/
COPY ./src/tools/yarn-plugin-tinymce.js /elabftw/src/tools/yarn-plugin-tinymce.js
COPY ./src/scss/_tinymce.scss /elabftw/src/scss/_tinymce.scss
COPY ./src/patches /elabftw/src/patches
RUN yarn install --immutable

# 3. Application source and production build
COPY ./VERSION /elabftw/VERSION
COPY ./bin /elabftw/bin
COPY ./.babelrc ./builder.js ./node-builder.js ./tsconfig.json /elabftw/
COPY ./src /elabftw/src
COPY ./var /elabftw/var
COPY ./web /elabftw/web

RUN yarn run buildall:prod \
    && /usr/bin/php84 -d memory_limit=512M -d open_basedir='' /usr/local/bin/composer dump-autoload --no-dev -a \
    && sed -i -e "s/%REPLACED_AT_BUILD_TIME%/$(openssl rand -hex 4)/" /elabftw/web/spreadsheet.html \
    && rm -rf /var/cache/elabftw \
    && rm -f /elabftw/.pnp.cjs /elabftw/.pnp.loader.mjs

###########
# RUNTIME #
###########
FROM ${ELABIMG_BASE} AS runtime

ARG ELABFTW_VERSION=
ENV ELABFTW_VERSION=${ELABFTW_VERSION}

LABEL org.opencontainers.image.title="eLabFTW (custom fork)" \
      org.opencontainers.image.description="Custom usability fork of eLabFTW with Team Hub, Folders, Relation Graph canvas, and Lab Assistant Chat" \
      org.opencontainers.image.licenses="AGPL-3.0-only" \
      org.opencontainers.image.version="${ELABFTW_VERSION}"

RUN rm -rf /elabftw
COPY --from=builder /elabftw /elabftw
# Avoid `COPY --chmod=755` so builds still succeed on hosts without BuildKit/buildx
COPY ./containers/elabimg/entrypoint/docker-entrypoint.sh /usr/sbin/docker-entrypoint.sh
RUN chmod 755 /usr/sbin/docker-entrypoint.sh

WORKDIR /elabftw
