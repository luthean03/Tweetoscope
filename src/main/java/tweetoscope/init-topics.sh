#!/bin/bash
set -e

BOOTSTRAP_SERVERS=${KAFKA_BOOTSTRAP_SERVERS:-kafka:9092}
REPLICATION_FACTOR=${REPLICATION_FACTOR:-1}

echo "🔧 Creating Kafka topics..."
echo "📡 Bootstrap Servers: $BOOTSTRAP_SERVERS"
echo "🔁 Replication Factor: $REPLICATION_FACTOR"
echo ""

# Topic 1: raw-tweets (3 partitions, 1h retention)
kafka-topics --create --if-not-exists \
  --bootstrap-server $BOOTSTRAP_SERVERS \
  --topic raw-tweets \
  --partitions 3 \
  --replication-factor $REPLICATION_FACTOR \
  --config retention.ms=3600000
echo "✅ raw-tweets created (3 partitions, 1h retention)"

# Topic 2: filtered-tweets (3 partitions, 1h retention)
kafka-topics --create --if-not-exists \
  --bootstrap-server $BOOTSTRAP_SERVERS \
  --topic filtered-tweets \
  --partitions 3 \
  --replication-factor $REPLICATION_FACTOR \
  --config retention.ms=3600000
echo "✅ filtered-tweets created (3 partitions, 1h retention)"

# Topic 3: hashtags (6 partitions, 6h retention)
kafka-topics --create --if-not-exists \
  --bootstrap-server $BOOTSTRAP_SERVERS \
  --topic hashtags \
  --partitions 6 \
  --replication-factor $REPLICATION_FACTOR \
  --config retention.ms=21600000
echo "✅ hashtags created (6 partitions, 6h retention)"

# Topic 4: hashtag-counter-changelog (6 partitions, compact, infinite retention)
kafka-topics --create --if-not-exists \
  --bootstrap-server $BOOTSTRAP_SERVERS \
  --topic hashtag-counter-changelog \
  --partitions 6 \
  --replication-factor $REPLICATION_FACTOR \
  --config cleanup.policy=compact \
  --config retention.ms=-1
echo "✅ hashtag-counter-changelog created (6 partitions, compacted, infinite retention)"

# Topic 5: leaderboard (1 partition, compact, 24h retention)
kafka-topics --create --if-not-exists \
  --bootstrap-server $BOOTSTRAP_SERVERS \
  --topic leaderboard \
  --partitions 1 \
  --replication-factor $REPLICATION_FACTOR \
  --config cleanup.policy=compact \
  --config retention.ms=86400000
echo "✅ leaderboard created (1 partition, compacted, 24h retention)"

echo ""
echo "🎉 All topics created successfully!"
echo "💡 Replication Factor: $REPLICATION_FACTOR (DEV=1, PROD=3)"
