#! /bin/bash -e

# Retags the tested multi-arch image, test-build-<sha>, with the release tag, without rebuilding it

# shellcheck disable=SC1091
. ./set-multi-arch-image-env-vars.sh

echo "${DOCKER_PASSWORD?}" | docker login -u "${DOCKER_USER_ID?}" --password-stdin

./gradlew publishMultiArchContainerImages -P "multiArchTag=${MULTI_ARCH_TAG?}"
