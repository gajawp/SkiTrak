#!/usr/bin/env bash
# Give a host launched from the SkiTrak AMI its role, then start it.
#
#   sudo ./configure-role.sh --role ingest --broker-ip 172.31.x.x \
#        --analytics-ip 172.31.y.y --server-id ingest-1
#
# Roles may be combined on one host to save lab credit, e.g. --role data,consumer.
# Addresses are private IPv4: same-AZ private traffic is not billed, public is.

set -euo pipefail

ROLES=""
BROKER_IP=""
ANALYTICS_IP=""
SELF_IP=""
SERVER_ID=""
TOMCAT_MAX_THREADS="${TOMCAT_MAX_THREADS:-600}"

while [ $# -gt 0 ]; do
    case "$1" in
        --role)          ROLES="$2"; shift 2 ;;
        --broker-ip)     BROKER_IP="$2"; shift 2 ;;
        --analytics-ip)  ANALYTICS_IP="$2"; shift 2 ;;
        --self-ip)       SELF_IP="$2"; shift 2 ;;
        --server-id)     SERVER_ID="$2"; shift 2 ;;
        --max-threads)   TOMCAT_MAX_THREADS="$2"; shift 2 ;;
        *) echo "Unknown argument: $1" >&2; exit 1 ;;
    esac
done

if [ "$(id -u)" -ne 0 ]; then echo "Run with sudo." >&2; exit 1; fi
if [ -z "$ROLES" ]; then echo "--role is required." >&2; exit 1; fi
if [ -z "${RABBITMQ_PASSWORD:-}" ]; then
    echo "Export RABBITMQ_PASSWORD before running." >&2; exit 1
fi
if [ -z "${POSTGRES_PASSWORD:-}" ]; then
    echo "Export POSTGRES_PASSWORD before running." >&2; exit 1
fi

has_role() { case ",$ROLES," in *",$1,"*) return 0 ;; *) return 1 ;; esac; }

# IMDSv2 is required on current Amazon Linux images.
if [ -z "$SELF_IP" ]; then
    TOKEN="$(curl -fsS -X PUT http://169.254.169.254/latest/api/token \
        -H 'X-aws-ec2-metadata-token-ttl-seconds: 300')"
    SELF_IP="$(curl -fsS -H "X-aws-ec2-metadata-token: $TOKEN" \
        http://169.254.169.254/latest/meta-data/local-ipv4)"
fi
: "${BROKER_IP:=$SELF_IP}"
: "${ANALYTICS_IP:=$SELF_IP}"

log() { printf '\n== %s\n' "$*"; }

log "Kernel limits for several hundred concurrent connections"
cat > /etc/sysctl.d/99-skitrak.conf <<SYSCTL
net.core.somaxconn = 65535
net.ipv4.tcp_max_syn_backlog = 65535
net.ipv4.ip_local_port_range = 10000 65535
net.ipv4.tcp_tw_reuse = 1
net.ipv4.tcp_fin_timeout = 15
fs.file-max = 2000000
SYSCTL
sysctl -q --system

log "Shared environment"
install -d /etc/skitrak
cat > /etc/skitrak/skitrak.env <<ENVFILE
RABBITMQ_HOST=${BROKER_IP}
RABBITMQ_PORT=5672
RABBITMQ_USER=skitrak
RABBITMQ_PASSWORD=${RABBITMQ_PASSWORD}
RABBITMQ_VHOST=/
CHANNEL_POOL_SIZE=64
QUEUE_TTL_MS=86400000
QUEUE_MAX_LENGTH=1000000
SERVER_ID=${SERVER_ID:-ingest-1}
ANALYTICS_BASE_URL=http://${ANALYTICS_IP}:9091
CONSUMER_HTTP_HOST=0.0.0.0
CONSUMER_HTTP_PORT=9090
CONSUMER_DATA_DIR=/home/ec2-user/skitrak-consumer/data
CONSUMER_THREADS=10
CONSUMER_MIN_THREADS=10
CONSUMER_MAX_THREADS=10
CONSUMER_DYNAMIC_SCALING=false
CONSUMER_BATCH_SIZE=1000
CONSUMER_BATCH_WAIT_MS=100
CONSUMER_DB_CACHE_KB=131072
API_HOST=${SELF_IP}
API_PORT=9091
DATABASE_URL=host=127.0.0.1 port=5432 dbname=skitrak user=skitrak
PGPASSWORD=${POSTGRES_PASSWORD}
BATCH_SIZE=1000
FLUSH_MS=100
AMQP_READERS=10
DB_WRITERS=10
ENVFILE
chmod 600 /etc/skitrak/skitrak.env

if has_role broker; then
    log "RabbitMQ"
    systemctl start docker
    cd /home/ec2-user/skitrak/deployment
    # Bind to the private address so Tomcat and the consumers can reach it.
    RABBITMQ_BIND_ADDRESS="$SELF_IP" RABBITMQ_PASSWORD="$RABBITMQ_PASSWORD" \
        docker compose up -d
fi

if has_role data; then
    log "PostgreSQL"
    systemctl start docker
    cd /home/ec2-user/skitrak/database
    POSTGRES_PASSWORD="$POSTGRES_PASSWORD" docker compose up -d
fi

if has_role ingest; then
    log "Tomcat connector: maxThreads ${TOMCAT_MAX_THREADS}"
    # Stock maxThreads is 200. A POST holds its thread for the whole publish
    # confirm, so 200 threads caps one host near 200/confirm-latency requests/s
    # regardless of client concurrency.
    python3 - "$TOMCAT_MAX_THREADS" <<'PY'
import re, sys
threads = int(sys.argv[1])
path = "/opt/tomcat9/conf/server.xml"
with open(path) as handle:
    xml = handle.read()
tuned = (
    '<Connector port="8080" protocol="org.apache.coyote.http11.Http11Nio2Protocol"\n'
    f'               maxThreads="{threads}" minSpareThreads="50"\n'
    '               acceptCount="2000" maxConnections="20000"\n'
    '               connectionTimeout="20000" keepAliveTimeout="60000"\n'
    '               maxKeepAliveRequests="-1" tcpNoDelay="true"\n'
    '               redirectPort="8443" />'
)
pattern = re.compile(r'<Connector\s+port="8080".*?/>', re.DOTALL)
xml, count = pattern.subn(tuned, xml, count=1)
if count != 1:
    raise SystemExit(f"Expected exactly one port 8080 connector in {path}, replaced {count}.")
with open(path, "w") as handle:
    handle.write(xml)
print(f"Connector tuned to maxThreads={threads}.")
PY

    cat > /opt/tomcat9/bin/setenv.sh <<'SETENV'
# Heap and collector for the ingest tier. ZGC keeps pause times off the
# publish-confirm path, which is what the POST latency is made of.
CATALINA_OPTS="-XX:+UseZGC -XX:+ZGenerational -Xms3g -Xmx3g -XX:MaxDirectMemorySize=512m"
export CATALINA_OPTS
SETENV
    chmod +x /opt/tomcat9/bin/setenv.sh
    chown ec2-user:ec2-user /opt/tomcat9/bin/setenv.sh

    systemctl enable --now skitrak-tomcat
fi

if has_role consumer; then
    log "Live leaderboard consumer"
    systemctl enable --now skitrak-consumer
fi

if has_role data; then
    log "Analytics writer and stats API"
    systemctl enable --now skitrak-analytics
fi

log "Role(s) '${ROLES}' configured on ${SELF_IP}"
printf 'broker=%s analytics=%s\n' "$BROKER_IP" "$ANALYTICS_IP"
