# SkiTrak EC2 fleet

Scripts for running the SkiTrak stack across separate EC2 instances instead of a
single host. The Assignment 3 results were measured with the client, Tomcat,
RabbitMQ, PostgreSQL and the consumer all sharing one Docker VM on a Mac, with
the client pointed at `127.0.0.1`. The broker alone was using about three cores,
and 128 client threads bought 1.1% more throughput for 4× the service time, so
the single host is the constraint. Separating the tiers is the change that matters.

These scripts were written on 1 December 2026 and are **not yet proven against a
live fleet**: `bootstrap-ami.sh` has been syntax-checked but never executed on an
instance. The EC2 observations quoted below come from a deployment that was
exercised and then terminated the same day; see `results/ec2-scaling/`.

## Why the bake-first order

Lab credit is billed per instance-hour, so the cost is dominated by how long
hosts are *running*, not how many there are. Configuring five machines
interactively bills five machines for the whole configuration. Instead:

1. Launch **one** instance, run `bootstrap-ami.sh`, snapshot it as an AMI.
2. Terminate that instance.
3. Launch the fleet from the AMI only when the test is ready to run.
4. `teardown.sh` the moment the run finishes.

Steps 1–2 bill one host. Step 3 boots in a minute instead of twenty.

## Fleet

Five hosts, all in **one availability zone** — same-AZ private traffic is free,
cross-AZ and public traffic is billed.

| Role | Count | Runs |
| --- | --- | --- |
| `client` | 2 | Two JVMs per host, 128 threads each (512 threads total) |
| `ingest` | 1 | Tomcat 9 + the WAR |
| `broker` | 1 | RabbitMQ in Docker |
| `data,consumer` | 1 | PostgreSQL, the analytics writer, the live leaderboard |

Roles combine on one host (`--role data,consumer`) when credit is tight.

## Security group

One group for the whole fleet, with a self-referencing rule so members can reach
each other on the private addresses. Nothing below should be open to the internet
except SSH.

| Port | From | Why |
| --- | --- | --- |
| 22 | your IP only | SSH |
| 8080 | security group + your IP | Tomcat ingest and the health check |
| 5672 | security group | AMQP |
| 9090 | security group | Live leaderboard diagnostics |
| 9091 | security group | Analytics stats API |

RabbitMQ's management port (15672) and PostgreSQL (5432) stay bound to loopback
by their compose files. Reach them through an SSH tunnel, not a security-group
rule.

## Running it

```bash
# 1. Bake, on a fresh Amazon Linux 2023 instance
scp -i "$KEY" deployment/ec2/bootstrap-ami.sh ec2-user@$HOST:/tmp/
ssh -i "$KEY" ec2-user@$HOST 'sudo bash /tmp/bootstrap-ami.sh'
# then: create image from this instance, and terminate it

# 2. Launch the fleet from the AMI, tagged Project=SkiTrak and Role=<role>

# 3. Ship the artifacts (builds locally first)
./deployment/ec2/sync-host.sh --host "$INGEST"   --role ingest
./deployment/ec2/sync-host.sh --host "$BROKER"   --role broker
./deployment/ec2/sync-host.sh --host "$DATA"     --role data,consumer
./deployment/ec2/sync-host.sh --host "$CLIENT_1" --role client

# 4. Configure each host with the private addresses
ssh -i "$KEY" ec2-user@$BROKER \
  "export RABBITMQ_PASSWORD=... POSTGRES_PASSWORD=...; \
   sudo -E /home/ec2-user/configure-role.sh --role broker"

ssh -i "$KEY" ec2-user@$INGEST \
  "export RABBITMQ_PASSWORD=... POSTGRES_PASSWORD=...; \
   sudo -E /home/ec2-user/configure-role.sh --role ingest \
     --broker-ip $BROKER_PRIVATE --analytics-ip $DATA_PRIVATE --server-id ingest-1"

# 5. Run, from a client host. See "Driving a split fleet" below for the
#    environment variables that point the runner at the fleet.
python load-tests/run_baseline.py --stress

# 6. Stop the billing
./deployment/ec2/teardown.sh --list
./deployment/ec2/teardown.sh
```

## The measured EC2 bottleneck (1 Dec runs)

`results/ec2-scaling/` already contains EC2 runs, and they read very differently
from the laptop runs:

| Run | Threads | Ingest swipes/s | Implied latency |
| --- | --- | --- | --- |
| `one-target` | 128 | 2,717 | 47.1 ms |
| `two-targets` | 128 | 2,743 | 46.7 ms |
| `ec2-client-two-targets-10-writers` | 128 | 3,500 | 36.6 ms |
| `ec2-client-256-threads` | 256 | 4,066 | 63.0 ms |
| `ec2-client-256-threads-broker-resize` | 256 | 7,549 | 33.9 ms |

Two things stand out. Doubling the ingest tier from one target to two changed
nothing (2,717 → 2,743), so the ingest tier was never the constraint. And the
per-request latency is 34–63 ms against 6.6 ms on the laptop, so the EC2 path is
an order of magnitude slower per swipe, not faster.

The broker resize fixed the first ceiling: broker host CPU falls from a 97% peak
to a 14% mean, and available memory goes from 1.4 GB to 7.2 GB. But the backlog
got *worse*, peaking at 286,862 ready messages, because the delivery side did not
move:

- `resort_publish_rate` peaks at 9,448/s
- `resort_deliver_rate` peaks at 3,416/s and will not go higher in any run
- `resort_unacked` sits at **exactly 2,000** in both runs

2,000 is 10 resorts times `CONSUMER_BATCH_SIZE=200`. Each resort coordinator
holds one batch in flight and waits for its H2 transaction to commit before
taking another, so the consumer tier is capped near 3,400/s by construction.
The deployed systemd drop-in also sets `CONSUMER_THREADS=2`, below the code's
own default of 10.

So after the broker resize the order is: **consumer tier first**, Tomcat's
200-thread connector second, instance sizing third. `configure-role.sh` now sets
`CONSUMER_BATCH_SIZE=1000`, `CONSUMER_BATCH_WAIT_MS=100` and
`CONSUMER_THREADS=10`, which raises the in-flight ceiling from 2,000 to 10,000.
Those are environment variables: re-testing them costs nothing but a restart.

## What was tuned, and why

**Tomcat connector.** The repository's `server.xml` had a bare connector, so it
used Tomcat's default `maxThreads="200"`. Every POST holds its worker thread
until the RabbitMQ publish confirm returns — about 6.5 ms in the Assignment 3
runs — so 200 threads caps a single host near `200 / 0.0065` ≈ 30,000 requests/s
no matter how much client concurrency is aimed at it. `configure-role.sh` raises
it to 600 and sets `acceptCount`/`maxConnections` to match.

**Heap and collector.** There was no `setenv.sh`, so Tomcat ran with the default
heap and collector. The ingest tier now gets a fixed 3 GB heap under ZGC, keeping
collection pauses off the publish-confirm path.

**Kernel limits.** 512 concurrent connections needs a larger `somaxconn`,
listen backlog and ephemeral port range than the defaults.

**Writer parallelism.** `AMQP_READERS` and `DB_WRITERS` go from 2 to 10, one per
resort queue, and the batch size from 500 to 1,000. PostgreSQL peaked at 12% CPU
in the Assignment 3 runs, so this capacity was already paid for.

## Notes

- `bootstrap-ami.sh` pins Corretto 21 because the consumer unit uses
  `-XX:+ZGenerational`, which exists in JDK 21 but was removed in JDK 24. Raising
  `CORRETTO_MAJOR` without also editing that flag gives an unrecognised-option
  failure at startup.
- Tomcat is fetched from `archive.apache.org`, which keeps every 9.0.x release.
  `dlcdn.apache.org` only carries the current one and 404s on older pins.
- Learner Lab credentials are session-scoped and expire when the lab stops. A
  long deployment usually needs them refreshed at least once.
- Learner Lab *stops* rather than terminates instances at session end, and
  stopped instances still bill their EBS volumes. Terminate explicitly.

## Driving a split fleet

`load-tests/run_baseline.py` orchestrates a whole run: it starts the analytics
writer, samples queue depth and host CPU, and writes `summary.json`,
`monitor.jsonl` and the plots the report is built from. It takes its topology
from the environment, and every default is the single-host stack, so an
unconfigured run behaves exactly as it always has.

| Variable | Default | Purpose |
| --- | --- | --- |
| `SKITRAK_BASE_URL` | `http://127.0.0.1:18081/ski-servlet` | Tomcat ingest |
| `SKITRAK_HOT_URL` | `http://127.0.0.1:9090` | Live leaderboard consumer |
| `SKITRAK_API_URL` | `http://127.0.0.1:9091` | Analytics writer and stats API |
| `SKITRAK_RABBIT_MGMT_URL` | `http://127.0.0.1:15672` | Broker management API |
| `SKITRAK_PG_HOST` / `SKITRAK_PG_PORT` | `127.0.0.1` / `5432` | PostgreSQL |
| `SKITRAK_MANAGED_WRITER` | `1` | `0` adopts the running `skitrak-analytics` service instead of starting a second writer |
| `SKITRAK_CPU_MODE` | `docker` | `ssh` reads `/proc` on each fleet host; `none` skips CPU sampling |
| `SKITRAK_SSH_HOSTS` | — | `label=user@host` pairs, comma separated, for `ssh` mode |
| `SKITRAK_SSH_KEY` | — | Identity file for `ssh` mode |

In `ssh` mode the sampler reads `/proc/stat` and `/proc/meminfo` on each host in
parallel and reports CPU as the delta between consecutive samples, in the same
shape `docker stats` produces, so the summary's parser is unchanged. Host-level
statistics that only exist locally — the database volume's free space — are
recorded as `null` rather than guessed.

Example, from a client host:

```bash
export SKITRAK_BASE_URL="http://$INGEST_PRIVATE:8080/ski-servlet"
export SKITRAK_HOT_URL="http://$DATA_PRIVATE:9090"
export SKITRAK_API_URL="http://$DATA_PRIVATE:9091"
export SKITRAK_RABBIT_MGMT_URL="http://$BROKER_PRIVATE:15672"
export SKITRAK_PG_HOST="$DATA_PRIVATE"
export SKITRAK_MANAGED_WRITER=0
export SKITRAK_CPU_MODE=ssh
export SKITRAK_SSH_KEY=~/.ssh/skitrak.pem
export SKITRAK_SSH_HOSTS="ingest=ec2-user@$INGEST_PRIVATE,broker=ec2-user@$BROKER_PRIVATE,data=ec2-user@$DATA_PRIVATE"
export RABBITMQ_PASSWORD=... PGPASSWORD=...

python load-tests/run_baseline.py --stress
```

The SSH sampling and the unmanaged-writer path are unit-tested but have not been
run against a live fleet. Budget time for the first wiring.
