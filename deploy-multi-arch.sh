#! /bin/bash -e

# Retags the tested multi-arch image, test-build-<sha>, with the release tag, without rebuilding it

echo "${DOCKER_PASSWORD?}" | docker login -u "${DOCKER_USER_ID?}" --password-stdin

./gradlew publishMultiArchContainerImages -P "multiArchTag=${MULTI_ARCH_TAG?}"
