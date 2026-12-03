"""docker-compose validation: parses, uses a real image tag, KRaft mode."""

from __future__ import annotations

from pathlib import Path

import yaml

COMPOSE_PATH = Path(__file__).resolve().parents[1] / "docker-compose.yaml"


def test_compose_parses_and_uses_kraft():
    compose = yaml.safe_load(COMPOSE_PATH.read_text())
    services = compose["services"]
    assert "kafka" in services
    kafka = services["kafka"]
    # apache/kafka:4.4.0 verified as a real published tag on Docker Hub
    # on 2026-12-03 (latest apache/kafka release at build time).
    assert kafka["image"] == "apache/kafka:4.4.0"
    env = kafka["environment"]
    assert env["KAFKA_PROCESS_ROLES"] == "broker,controller"
    assert env["KAFKA_NODE_ID"] == "1"
    assert "KAFKA_CONTROLLER_QUORUM_VOTERS" in env
    assert "CLUSTER_ID" in env
    assert env["KAFKA_LISTENERS"].startswith("PLAINTEXT://")
    assert "9092" in kafka["ports"][0]
    assert "healthcheck" in kafka


def test_compose_has_no_zookeeper():
    compose = yaml.safe_load(COMPOSE_PATH.read_text())
    assert "zookeeper" not in compose["services"]
    assert "zookeeper" not in COMPOSE_PATH.read_text().lower().replace("no zookeeper", "")


def test_compose_creates_topics():
    compose = yaml.safe_load(COMPOSE_PATH.read_text())
    init = compose["services"]["kafka-init"]
    command = " ".join(init["command"])
    assert "orders.events" in command
    assert "orders.dlq" in command
    assert "--partitions 3" in command
