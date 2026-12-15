#!/usr/bin/env bash
# Mid-batch crash test. Produces N events to a fresh topic, then:
#   run A: Spark is kill -9'd (python + JVM) right after its first batch commits, then restarted
#   run B: same topic, no crash
# and compares the two result tables row by row. Needs Kafka + Postgres from up.sh.
set -euo pipefail; cd "$(dirname "$0")/.."
N=${N:-600000}; T=$(date +%s); TOPIC=crash.$T; K=.tools/kafka_2.13-4.4.0/bin
PSQL="psql -q -At -h /tmp/evpg -p 5433 -U ev -d ev"
for t in crash_a_$T crash_b_$T; do $PSQL -c "create table $t (like wiki_window_counts including all)"; done
$K/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic $TOPIC --partitions 6 --replication-factor 1 >/dev/null
python3 - <<PY
import json, random
random.seed(1)
with open("run/payload.txt", "w") as f:
    for _ in range(2000):
        f.write(json.dumps({"wiki": random.choice(["enwiki","dewiki","frwiki","commonswiki"]),
            "type": random.choice(["edit","new","log"]), "bot": random.random() < .3,
            "ts": $T - 3600 + random.randint(0, 3000), "delta": random.randint(-500, 1500)}) + "\n")
PY
$K/kafka-producer-perf-test.sh --topic $TOPIC --num-records $N --payload-file run/payload.txt \
  --payload-delimiter '\n' --throughput -1 --producer-props bootstrap.servers=localhost:9092 | tail -1

spark() { TOPIC=$TOPIC TABLE=$1 CKPT=run/ckpt-$1 nohup .venv/bin/python spark/stream.py >run/spark-$1.log 2>&1 & echo $!; }
stop() { local j; j=$(pgrep -P "$1" java || true); kill ${2:-} $j "$1" 2>/dev/null || true; }
caught_up() { until [ "$(ls run/ckpt-$1/commits 2>/dev/null | wc -l)" -ge "$(ls run/ckpt-$1/offsets | wc -l)" ] \
  && [ "$(ls run/ckpt-$1/offsets 2>/dev/null | wc -l)" -ge $(( N / 200000 + 1 )) ]; do sleep 3; done; sleep 10; }

A=crash_a_$T; P=$(spark $A)
until grep -q "batch 0:" run/spark-$A.log; do sleep 1; done
# wait until a batch is planned (offsets written) but not yet committed, so the kill lands mid-batch
until [ "$(ls run/ckpt-$A/offsets | wc -l)" -gt "$(ls run/ckpt-$A/commits | wc -l)" ]; do sleep 0.2; done
stop $P -9
echo "killed -9 with $(ls run/ckpt-$A/offsets | wc -l) planned / $(ls run/ckpt-$A/commits | wc -l) committed batches"
P=$(spark $A); caught_up $A; stop $P
B=crash_b_$T; P=$(spark $B); caught_up $B; stop $P

$PSQL <<SQL
select 'crash run:    rows='||count(*)||' events='||sum(events) from $A;
select 'no-crash run: rows='||count(*)||' events='||sum(events) from $B;
select 'differing rows: '||count(*) from ((table $A except table $B) union all (table $B except table $A)) d;
select 'dropped as late by the watermark: '||($N - sum(events)) from $B;
SQL
