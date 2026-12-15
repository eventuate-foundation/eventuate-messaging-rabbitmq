# shellcheck shell=bash
# Sourced by every CircleCI job: names the image that the jobs build, test and publish, tagged by commit

export MULTI_ARCH_TAG=test-build-${CIRCLE_SHA1?}
export RABBITMQ_MULTI_ARCH_IMAGE=eventuateio/eventuate-rabbitmq:$MULTI_ARCH_TAG
