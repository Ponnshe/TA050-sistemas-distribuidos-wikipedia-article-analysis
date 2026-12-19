# Wikipedia Article Analysis: a fault-tolerant distributed pipeline in Go

A distributed system that processes Wikipedia articles (English and French, in
Parquet format) and answers **five analytical queries** over them. It scales
horizontally, survives random node failures without losing or duplicating
results, and is validated automatically against a sequential reference
implementation while a chaos monkey kills containers at random.

It was built for *Distributed Systems I* (course code TA050) as a team project,
in two stages: first a scalable message-oriented pipeline, then a fault
tolerance layer on top of it.

## Highlights

- **Message-oriented pipeline** of 16 worker types (11 processing stages and 5
  result sinks) connected through RabbitMQ, each one horizontally scalable and
  sharded by `client_id` or `article_id`.
- **Custom binary protocol** for the wire (TCP between client, load balancer and
  gateway; AMQP between workers), hand-encoded with big-endian primitives. No
  JSON or third-party serializers on the wire.
- **Own fault tolerance stack, no libraries**: Bully leader election over TCP,
  UDP heartbeats, and container restarts. Docker is used only to restart a
  container, never to decide whether a node is alive.
- **Exactly-once delivery to the client** through deterministic message IDs,
  deduplication, and acking only after the state has been persisted.
- **Crash-safe persistence**: write-ahead log with CRC32C per record, snapshots,
  tombstones and group commit. A torn last record is detected on recovery and
  truncated.
- **Automated failure scenarios**: random kills, total catastrophe, leader
  election, client/gateway crashes and message duplication, each checked against
  a sequential oracle.

## What it computes

| Query | Question |
|-------|----------|
| Q1 | English articles last modified up to 2020 (inclusive). |
| Q2 | Images of biography articles (section contains `biography` or `biographie`) up to 2020, downloaded from their `ImageURL`. |
| Q3 | Unique words shared by English and French abstracts (stopwords and punctuation removed), sorted alphabetically. |
| Q4 | Top 20 most frequent words across all abstracts (counted once per abstract, ties broken alphabetically). |
| Q5 | Articles from 2021 on whose unique-word count exceeds the average of articles up to 2020. |

Each query is delivered to the client as one complete result package, sent as
soon as that query is ready and independently of the others. The client is
passive: it never aggregates, sorts or reconciles fragments. It receives exactly
five result packages plus control messages (`Redirect`, `Ack`, `EOF`) and writes
them to `query_N_result.txt`.

## Architecture

```
                     ┌───────────────┐
  client(s) ───────► │ load_balancer │  assigns a gateway (round robin)
     │               └───────────────┘
     │ streams batches of whole rows over TCP
     ▼
┌──────────┐     ┌────────────────────────────────────────────────┐
│ gateway  │◄───►│ RabbitMQ (MOM)                                 │
│ (xN)     │     │                                                │
└──────────┘     │ column_filter ─► year_filter ─► english_filter ─► q1 sink
                 │            │              └──► bio_filter ─► image_downloader ─► q2 sink
                 │            └──► vocabulary_extractor ─► shared_words_aggregator ─► q3 sink
                 │                          │          └──► partial_top_aggregator ─► q4 sink
                 │                          └──► year_splitter ─► old_articles_averager ─┐
                 │                                          └──► above_average_filter ◄──┘
                 │                                                     └──► q5 sink
                 └────────────────────────────────────────────────┘
                                      ▲
   health_checker cluster ── UDP heartbeats ──┘  (Bully leader election over TCP,
   restarts dead containers via `docker restart`)
```

Components:

- **client** asks the load balancer for a gateway (`Redirect`), streams its
  Parquet rows in batches, and stores the five results.
- **load_balancer** is a single TCP node that assigns gateways round robin.
- **gateway** bridges TCP and the message broker, and routes by `ClientID`
  (which embeds the gateway ID).
- **workers** are the pipeline stages. Every worker follows the same shape:
  `New`, `Run`, `handleMessage`, delegating to a shared `pipeline.Node` that
  handles deduplication, EOF barriers with counts, persistence and ack.
- **health_checker** is a cluster that monitors every node. The leader is chosen
  with a Bully election, liveness is checked with UDP heartbeats, and a dead
  node is restarted through the Docker socket.
- **image_downloader** nodes also elect a leader that owns the global pause when
  the Wikimedia API rate limits (HTTP 429), so no node sleeps on its own.

### Fault tolerance in more detail

- **Idempotency.** Internal messages carry `client_id`, `mcode`, `sender` and a
  deterministic `msg_id`. Every emission is deterministic (map keys are sorted
  before being split into chunks), so a replayed message produces the same ID
  and is dropped as a duplicate.
- **Ack discipline.** Workers never ack directly. `pipeline.Node` acks after
  the data is durable, so a crash before that point only causes a redelivery.
- **State on disk.** Stateful nodes keep a WAL per client. Accumulators either
  retain raw data in the WAL or compact a state into a snapshot. Nothing lives
  only in RAM.
- **Cleanup.** Per-client state, files and in-memory data are released when a
  query finishes and when a client disconnects or fails.

## Repository layout

```
src/
  client/  load_balancer/  gateway/  health_checker/
  workers/            # column_filter, vocabulary_extractor, year_splitter,
                      # year_filter, english_filter, bio_filter, image_downloader,
                      # old_articles_averager, above_average_filter,
                      # shared_words_aggregator, partial_top_aggregator,
                      # result_aggregator (sinks for Q1..Q5)
  common/             # pipeline, persistence (WAL), leader_election (Bully),
                      # middleware (RabbitMQ), message_protocol, record, utils
  rabbitmq/           # broker image and configuration
scripts/              # input generators, sequential oracle, output comparators,
                      # chaos monkey, docker-compose generator
demo/                 # one folder per failure scenario
docker-compose.yaml   # generated by scripts/update_docker_compose.py
```

## Running it

### Requirements

- Docker and Docker Compose
- Go (see `go.mod`) for the sequential oracle and unit tests
- Python 3 for the scripts. Input generation also needs `kagglehub`

### 1. Get input data

Inputs come from the Kaggle dataset
`wikimedia-foundation/wikipedia-structured-contents`:

```bash
python3 scripts/generate_same_inputs.py
```

Edit `scripts/configs/generate_same_inputs_config.json` to choose the number of
clients and how many English and French files each one gets. Two files of each
language is roughly 178 MB per client, which is a good size to start with.

### 2. Start the system

```bash
make up        # builds and starts every service, then follows the logs
make down      # stops and removes containers and volumes
```

The number of nodes of each type is configured in
`scripts/configs/update_docker_compose_config.json`. After changing it,
regenerate the compose file:

```bash
python3 scripts/update_docker_compose.py
```

Results are written to `data/output/output_<client>/`.

### 3. Compute the reference result

```bash
go run scripts/solve_sequencially.go
```

This writes the expected results to `data/expected_results/results_<client>/`
using a plain sequential implementation.

### 4. Compare

```bash
python3 scripts/compare_all_outputs.py -c 0   # client 0; use -c 1, -c 2, ...
```

### Failure scenarios

Each scenario has its own scaled-down compose configuration under `demo/`:

| Scenario | Command | What it shows |
|----------|---------|---------------|
| Random kills | `python3 demo/random_kills_scenario/manual/run_scenario.py` | A chaos monkey kills a random node every 10 s. Results must match the oracle. |
| Catastrophe | `python3 demo/catastrophy_scenario/run_scenario.py` | Every node except clients, gateways, load balancer and one health checker is killed at once. |
| Leader election | `python3 demo/leader_election_scenario/run_scenario.py` | Only the health checker cluster runs while leaders are killed. |
| Client and gateway crashes | `python3 demo/client_gateway_scenario/run_scenario.py` | A client and the gateways are killed mid run. |
| Message duplication | `python3 demo/duplication_scenario/run_scenario.py` | Every node republishes messages with probability 0.2 to prove idempotency. |

### Unit tests

```bash
go test ./...
```

## Tech stack

Go, RabbitMQ (`amqp091-go`), Parquet (`parquet-go`), Docker and Docker Compose,
Python 3 for tooling.

## Team

Built by a team of three:

- **Ponnshe** (Nervo Olalla)
- **Micaela** ([micakaima](https://github.com/micakaima))
- **nancy-ni**

The original repository is
[micakaima/TA050-sistemas-distribuidos-wikipedia-article-analysis](https://github.com/micakaima/TA050-sistemas-distribuidos-wikipedia-article-analysis).
This copy keeps the full history.

The design report (in Spanish) is in `docs/`.
