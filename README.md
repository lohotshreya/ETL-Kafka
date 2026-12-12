# ETL and Real-Time Stream Processing with Apache Kafka and Apache Spark

This repository contains practical laboratory implementations covering distributed event streaming with Apache Kafka, containerized cluster orchestration with Docker and Docker Compose, and batch/stream data processing using Python and Apache Spark (PySpark).

# Prerequisites

Ensure the following tools and runtimes are installed on your host machine before executing the experiments:

Docker Desktop (with Docker Engine and Docker Compose v2+)

Python 3.10+ (with venv and pip)

Java Development Kit (JDK 8, 11, or 17) with JAVA_HOME configured (required for local PySpark execution)

Apache Kafka Image: apache/kafka:4.3.1 (KRaft mode)

# Experiments Overview

## Experiment 1: Installing Kafka on a Single Node using Docker

Deploys an isolated single-broker Apache Kafka instance in KRaft mode using the official apache/kafka:4.3.1 Docker image and exposes port 9092 to the host machine.

## Experiment 2: Single-Node Kafka Setup and Python Producer/Consumer

Demonstrates the decoupled publish-subscribe pattern using Python and the kafka-python library. Covers programmatic topic administration (KafkaAdminClient), UTF-8 message serialization, asynchronous publishing (KafkaProducer), and consumer group offset tracking (KafkaConsumer).

## Experiment 3: Multi-Broker Kafka Cluster using Docker Compose

Orchestrates a three-node fault-tolerant Kafka cluster (kafka-1, kafka-2, kafka-3) running in combined broker/controller KRaft quorum mode. Configures split-horizon listeners for internal container communication (19092) and external host access (29092, 39092, 49092), and verifies partition leadership and in-sync replicas (ISR).

## Experiment 4: Data Processing with Apache Spark using PySpark

Implements core ETL transformations using PySpark DataFrames in local multi-core mode (local[*]). Demonstrates schema inspection, column projection, conditional filtering, sorting, derived column computation, deduplication, and grouped aggregations (count, avg, sum).

## Experiment 5: Word Count Stream Processing on a Three-Broker Cluster

Builds an end-to-end real-time streaming ETL pipeline across the three-broker Kafka cluster:

Extract: word_producer.py ingests interactive text input and publishes records to an input topic.

Transform: word_count.py consumes incoming sentences, normalizes text, and maintains stateful running word frequencies.

Load: Aggregated counts are published to the word-counts topic and verified via the Kafka console consumer.
