#!/bin/bash

create_network() {
  echo "Checking if docker network rce-finder-net exists..."
  
  if docker network ls | grep rce-finder-net > /dev/null; then
    echo "Docker network rce-finder-net already exists"
  else
    echo "Docker network rce-finder-net does not exist"
    echo "Creating docker network rce-finder-net..."
    docker network create rce-finder-net
  fi
}

start_rabbitmq() {
  echo "Checking if RabbitMQ container is running..."
  
  if docker ps | grep rabbitmq > /dev/null; then
    echo "RabbitMQ container is already running"
  else
    echo "RabbitMQ container is not running"
    echo "Starting RabbitMQ container..."
    docker run -d --network rce-finder-net --name rabbitmq -p 5672:5672 -p 15672:15672 rabbitmq:3-management
    echo "Waiting for RabbitMQ to properly start..."
    sleep 50
  fi
}

start_hoarder() {
  echo "Checking if hoarder container is running..."
  
  if docker ps | grep rce_finder-hoarder > /dev/null; then
    echo "Hoarder container is already running"
  else
    echo "Hoarder container is not running"
    echo "Starting hoarder container..."
    docker run -d --network rce-finder-net --name hoarder -v ./running_workspace/:/running_workspace/ rce_finder-hoarder /bin/hoarder -rabbitmq-url amqp://guest:guest@rabbitmq:5672/
  fi
}

start_inspector() {
  echo "Checking if inspector container is running..."
  
  if docker ps | grep rce_finder-inspector > /dev/null; then
    echo "Inspector container is already running"
  else
    echo "Inspector container is not running"
    echo "Starting inspector container..."
    docker run -d --network rce-finder-net --name inspector -v ./running_workspace:/running_workspace/ rce_finder-inspector /bin/inspector -rabbitmq-url amqp://guest:guest@rabbitmq:5672/ -config /running_workspace/configs.yml -skip-sig
  fi
}

start_job() {
  local config=$1
  local url_file=$2
  
  echo "Starting reaper job..."
  echo "Using config: $config"
  echo "URL file: $url_file"
  
  docker run --rm -v ./running_workspace/:/tmp/ --network rce-finder-net rce_finder-reaper reaper -config $config -file /tmp/$url_file -rabbitmq-url amqp://guest:guest@rabbitmq:5672/
}

if [ "$#" -lt 1 ]; then
  echo "Usage: $0 <command> [options]"
  echo "Commands:"
  echo "  env           - Setup environment (network, rabbitmq, hoarder, inspector)"
  echo "  job <config> <url_file> - Start a job with config and URL file"
  exit 1
fi

command="$1"

case "$command" in
  "env")
    echo "Setting up environment..."
    create_network
    start_rabbitmq
    start_hoarder
    start_inspector
    exit 0
    ;;
  "job")
    if [ "$#" -lt 3 ]; then
      echo "Error: Missing arguments for job command"
      echo "Usage: $0 job <config> <url_file>"
      exit 1
    fi
    config="$2"
    url_file="$3"
    start_job "$config" "$url_file"
    exit 0
    ;;
  *)
    echo "Unknown command: $command"
    echo "Commands:"
    echo "  env           - Setup environment (network, rabbitmq, hoarder, inspector)"
    echo "  job <config> <url_file> - Start a job with config and URL file"
    exit 1
    ;;
esac
