"""Compose file and prometheus.yml look sane."""

from __future__ import annotations

from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[1]


def test_compose_services() -> None:
    data = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    services = data["services"]
    for name in ("broker", "seed", "processor", "generator", "dashboard", "prometheus"):
        assert name in services, name
    assert "9102:9102" in services["broker"]["ports"]
    assert "8080:8080" in services["dashboard"]["ports"]
    seed_deps = services["processor"]["depends_on"]
    assert "seed" in seed_deps


def test_prometheus_scrape_targets() -> None:
    data = yaml.safe_load((ROOT / "configs/prometheus.yml").read_text(encoding="utf-8"))
    jobs = {c["job_name"] for c in data["scrape_configs"]}
    assert jobs == {
        "telp-broker",
        "telp-processor",
        "telp-dashboard",
    }


def test_dockerfile_present() -> None:
    text = (ROOT / "Dockerfile").read_text(encoding="utf-8")
    assert "telp" in text
    assert "EXPOSE" in text
