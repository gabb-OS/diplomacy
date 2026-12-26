# diplomacy

[![CI](https://github.com/gabb-OS/diplomacy/actions/workflows/check.yml/badge.svg)](https://github.com/gabb-OS/diplomacy/actions/workflows/check.yml)
A peer-to-peer geopolitical crysis - Distributed Systems course 2025-2026 @unibo

## Vision
I propose to design and implement Diplomacy, a decentralised peer-to-peer system in which each European country is an autonomous node that can communicate only with its geographical neighbours. The political map of Europe thus becomes the network topology: messages between distant countries must travel through intermediate nodes. Countries are used purely as a topology; no real-world political modelling is involved.

Every country runs as an independent process. There is no central coordinator: an observer only collects events to feed an interactive web map, from which the user can watch the network and eventually inject faults.

The core challenge is dealing with failures in a network where each node has only a local view. This means detecting that a neighbour is gone, limiting the spread of local failures, coping with network partitions, and bringing crashed nodes back to a consistent state. In the project's metaphor, a failure is a breakdown of diplomatic relations, and recovery is the resumption of diplomacy.
###Key Distributed Features

* Neighbour-only communication: nodes exchange messages only with adjacent countries, with multi-hop routing for everything else.
* Failure detection: nodes monitor their neighbours and adapt routing when one becomes unreachable.
* Cascading failures: a failure can overload nearby nodes and propagate across the network.
* Partitions: the system detects and shows when the network splits into disconnected regions.
* Recovery: crashed nodes can be restarted and brought back to a consistent state through checkpointing and message logging.

## Learning Goals

* Dependability: understanding crash and omission faults in a decentralised system, how to detect them, and how local failures propagate.
* Partitions & CAP: observing network partitions in practice and the trade-off between consistency and availability.
* Recovery: designing recovery mechanisms based on checkpointing and message logging.

## Intended Technologies

* Language: Python with asyncio.
* Communication: socket-based messaging between nodes.
* Deployment: Docker & Docker Compose, to run each country as a separate node.
* Visualization: a web dashboard with an interactive map of Europe, updated in real time.

## Intended Deliverables

* Source code (country node, observer, web map).
* Docker Compose setup to run the whole network.
* A fault-injection mechanism (crash a node, cut a link, restart a node) to demonstrate failures and recovery during the exam.
* Final Report.

## Usage Scenarios
* Normal Operation: a message between two distant countries is routed through intermediate nodes, and the map shows its path.
* Partition: a key country is crashed; its neighbours detect the failure, and the map shows a region of Europe becoming isolated.
* Cascade: the failure of a central country overloads its neighbours, and the map shows the failure spreading.
* Recovery: a crashed country is restarted and resumes its role in the network, recovering its state and the messages it missed.

## Development

Requires Python >= 3.11 and [Poetry](https://python-poetry.org/) (version pinned in `requirements.txt`).

```bash
pip install -r requirements.txt   # installs Poetry
poetry install                    # project + dev tools in .venv/
poetry run poe install-hooks      # once per clone: run the checks before every merge into development
poetry run poe compile            # byte-compile check
poetry run poe mypy               # static type check
poetry run poe test               # unit tests
poetry run poe launch             # the whole map, one process per country (Ctrl+C stops all)
```

## Status

- **Step 1, neighbours greet each other.** Each country is a separate process that talks only to its land
  neighbours over TCP (two connections per border, one per direction), greets them with `Hello`, notices a
  neighbour that closes its connection and redials it automatically.
- **Step 2, failure detection.** Each country sends a `Heartbeat` to every neighbour once per period; a
  neighbour from which nothing arrives for a whole timeout is *suspected*: its link is closed, it leaves the
  country's relations, and the border is torn down and redialled until the neighbour greets again. This
  detects neighbours that are frozen or cut off, which never close their connection.

Failure detector settings (the defaults are shown; the launcher forwards them to every country):

```bash
poetry run python -m diplomacy FR --heartbeat-period 1 --heartbeat-timeout 3
poetry run poe launch --heartbeat-period 1 --heartbeat-timeout 3
```

Try it with two terminals:

```bash
poetry run python -m diplomacy PT   # terminal 1
poetry run python -m diplomacy ES   # terminal 2, then press Ctrl+Z to freeze Spain
```

Within 3 seconds Portugal logs `ES has been silent for 3.0s, suspecting it` and `Lost contact with ES`.
Type `fg` in terminal 2 to resume Spain: the two countries greet each other again.

## Branching

Branching model: each roadmap step is developed on a `feature/...` branch, merged into `development`,
and `development` reaches `main` through a pull request.

```
feature/<step> --merge--> development --pull request--> main
```

Every push to `development` or `main` and every pull request into `main` runs the same checks on
GitHub Actions (`.github/workflows/check.yml`), on Python 3.11 and 3.14.
