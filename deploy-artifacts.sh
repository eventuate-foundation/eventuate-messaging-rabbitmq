#! /bin/bash -e

# Publishes the jars. deploy-multi-arch.sh publishes the eventuate-rabbitmq image

./gradlew publishEventuateArtifacts
