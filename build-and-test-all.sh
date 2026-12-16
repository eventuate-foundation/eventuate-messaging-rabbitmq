#! /bin/bash

set -e

# Builds the eventuate-rabbitmq image with the tag that docker-compose.yml uses, and then runs the tests against it.
# With --multi-arch, it tests the multi-arch image that the build-multi-arch-image-rabbitmq job pushed instead of a local build.
# Usage: build-and-test-all.sh [--multi-arch]

DOCKER_IMAGE_TAG=$(sed -n 's/^dockerImageTag=//p' gradle.properties)
IMAGE=eventuateio/eventuate-rabbitmq:$DOCKER_IMAGE_TAG

if [ "$1" = "--multi-arch" ] ; then
  # shellcheck disable=SC1091
  . ./set-multi-arch-image-env-vars.sh
  docker pull "$RABBITMQ_MULTI_ARCH_IMAGE"
  docker tag "$RABBITMQ_MULTI_ARCH_IMAGE" "$IMAGE"
else
  docker build -t "$IMAGE" rabbitmq
fi

export EVENTUATE_EVENT_TRACKER_ITERATIONS=120

./gradlew testClasses

./gradlew composeDown
./gradlew composeUp

# shellcheck disable=SC2086
./gradlew $GRADLE_OPTIONS cleanTest build $GRADLE_TASK_OPTIONS

./gradlew composeDown
