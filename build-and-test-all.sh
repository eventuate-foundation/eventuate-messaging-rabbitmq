#! /bin/bash

set -e

# Tags the eventuate-rabbitmq image with the tag that docker-compose.yml uses, and then runs the tests against it.
# In CircleCI, set-multi-arch-image-env-vars.sh sets RABBITMQ_MULTI_ARCH_IMAGE to the image that the
# build-multi-arch-image-rabbitmq job pushed, and that image is tested instead of a local build.

DOCKER_IMAGE_TAG=$(sed -n 's/^dockerImageTag=//p' gradle.properties)
IMAGE=eventuateio/eventuate-rabbitmq:$DOCKER_IMAGE_TAG

if [ -n "$RABBITMQ_MULTI_ARCH_IMAGE" ] ; then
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
