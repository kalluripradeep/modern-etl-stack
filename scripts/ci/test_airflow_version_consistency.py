"""Every place that decides which Airflow runs must agree.

Four files have a say, and they drifted apart without anything noticing:
pip pinned 3.4.1 for CVE-2026-107474 and CVE-2026-101030 while compose's
airflow-init still ran a stock 3.3.0 image -- and airflow-init is the service
that runs `db migrate` for everything else.

A security bump that lands in requirements.txt and not in the thing that
actually boots is the failure this guards: pip-audit goes green either way.
"""
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
failures = []


def check(name, condition, detail=""):
    if condition:
        print(f"  ok    {name}")
    else:
        failures.append(name)
        print(f"  FAIL  {name}" + (f" -- {detail}" if detail else ""))


def read(rel):
    return (ROOT / rel).read_text(encoding="utf-8")


def pinned(rel):
    m = re.search(r"^apache-airflow==(\S+)", read(rel), re.M)
    return m.group(1) if m else None


print("Airflow version consistency")

pin = pinned("requirements.txt")
check("requirements.txt pins a version", bool(pin), "nothing matched apache-airflow==")

check(
    "the runtime image subset pins the same version",
    pinned("docker/airflow/requirements-airflow.txt") == pin,
    f"requirements.txt says {pin}; they are deliberately kept in step",
)

check(
    "the Helm chart is told the version that actually runs",
    re.search(r'^airflowVersion:\s*"([^"]+)"', read("k8s/airflow/helm-values.yaml"), re.M).group(1) == pin,
    f"requirements-airflow.txt installs {pin} over the base image, so that is what boots",
)

# airflow-init runs `db migrate`. If it is a stock image on a tag of its own it
# migrates as whatever that tag ships, and every service waiting on it then
# comes up on the pinned version against a database prepared by another.
compose = read("docker-compose.yml")
init = compose[compose.index("  airflow-init:"):]
init = init[:init.index("\n  airflow-")] if "\n  airflow-" in init[2:] else init
check(
    "airflow-init builds the same image as the services waiting on it",
    "dockerfile: docker/airflow/Dockerfile" in init and "image: apache/airflow:" not in init,
    "it runs db migrate, so a stock image migrates the metadata DB as the wrong version",
)

check(
    "no service pins a stock apache/airflow image",
    "image: apache/airflow:" not in compose,
    "every airflow service should build from docker/airflow/Dockerfile",
)

print()
if failures:
    print(f"{len(failures)} check(s) failed")
    sys.exit(1)
print("All Airflow version guards passed")
