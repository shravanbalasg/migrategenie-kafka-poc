#!/usr/bin/env bash
set -euo pipefail

REGISTRY="sgprodregistry.azurecr.io"
CTX="produs"

deploy_producer() {
  echo "🚀 Building and deploying PRODUCER..."
  (
    cd producer
    docker build -t $REGISTRY/producer:latest .
  )
  docker push $REGISTRY/producer:latest

  kubectl config use-context $CTX
  kubectl delete job producer --ignore-not-found
  kubectl apply -f localkube/producer.yaml
}

deploy_consumer() {
  echo "🚀 Building and deploying CONSUMER..."
  (
    cd consumer
    docker build -t $REGISTRY/consumer:latest .
  )
  docker push $REGISTRY/consumer:latest

  kubectl config use-context $CTX
  kubectl delete deployment consumer --ignore-not-found
  kubectl apply -f localkube/consumer.yaml
}

main() {
  arg="${1:-*}"

  case "$arg" in
    producer)
      deploy_producer
      ;;
    consumer)
      deploy_consumer
      ;;
    "*"|"all"|"")
      deploy_producer
      deploy_consumer
      ;;
    *)
      echo "❌ Unknown arg: $arg"
      echo "Usage: $0 [producer|consumer|*]"
      exit 1
      ;;
  esac
}

main "$@"
