#!/usr/bin/env bash
# Install every SkiTrak dependency on a fresh Amazon Linux 2023 host.
#
# Run this once on a single instance, then snapshot that instance as an AMI and
# launch the rest of the fleet from the image. Baking the image is what keeps the
# lab bill down: configuration minutes are billed on one host instead of five.
#
# This script installs only. It starts nothing and picks no role; configure-role.sh
# does that at launch time.

set -euo pipefail

TOMCAT_VERSION="${TOMCAT_VERSION:-9.0.89}"
COMPOSE_VERSION="${COMPOSE_VERSION:-v2.29.7}"
CORRETTO_MAJOR="${CORRETTO_MAJOR:-21}"

log() { printf '\n== %s\n' "$*"; }

if [ "$(id -u)" -ne 0 ]; then
    echo "Run with sudo." >&2
    exit 1
fi

log "Base packages"
dnf -y update
dnf -y install \
    "java-${CORRETTO_MAJOR}-amazon-corretto-headless" \
    docker git tar gzip python3 python3-pip jq procps-ng sysstat

log "Docker and the compose plugin"
systemctl enable docker
usermod -aG docker ec2-user
install -d /usr/libexec/docker/cli-plugins
curl -fsSL \
    "https://github.com/docker/compose/releases/download/${COMPOSE_VERSION}/docker-compose-linux-$(uname -m)" \
    -o /usr/libexec/docker/cli-plugins/docker-compose
chmod +x /usr/libexec/docker/cli-plugins/docker-compose

log "Tomcat ${TOMCAT_VERSION}"
# archive.apache.org keeps every 9.0.x release; dlcdn only keeps the current one.
curl -fsSL \
    "https://archive.apache.org/dist/tomcat/tomcat-9/v${TOMCAT_VERSION}/bin/apache-tomcat-${TOMCAT_VERSION}.tar.gz" \
    -o /tmp/tomcat.tar.gz
install -d /opt/tomcat9
tar -xzf /tmp/tomcat.tar.gz -C /opt/tomcat9 --strip-components=1
rm -f /tmp/tomcat.tar.gz
# The shipped sample apps are an attack surface and slow startup; the WAR is the only app.
rm -rf /opt/tomcat9/webapps/examples /opt/tomcat9/webapps/docs \
       /opt/tomcat9/webapps/host-manager /opt/tomcat9/webapps/manager
chown -R ec2-user:ec2-user /opt/tomcat9

log "Application directories"
install -d -o ec2-user -g ec2-user \
    /home/ec2-user/skitrak \
    /home/ec2-user/skitrak-consumer \
    /home/ec2-user/skitrak-consumer/data \
    /home/ec2-user/skitrak/analytics \
    /home/ec2-user/skitrak/client \
    /home/ec2-user/skitrak/deployment \
    /home/ec2-user/skitrak/database

log "Python environment for the analytics writer"
sudo -u ec2-user python3 -m venv /home/ec2-user/skitrak/analytics/.venv
sudo -u ec2-user /home/ec2-user/skitrak/analytics/.venv/bin/pip install --quiet --upgrade pip
sudo -u ec2-user /home/ec2-user/skitrak/analytics/.venv/bin/pip install --quiet \
    'pika==1.3.2' 'psycopg[binary,pool]>=3.2,<3.4'

log "Pre-pulling container images"
# Pulling now means the AMI boots ready; a cold pull during a run perturbs the measurement.
systemctl start docker
docker pull rabbitmq:4.1-management
docker pull postgres:17
systemctl stop docker

log "systemd units (installed disabled; configure-role.sh enables one)"

cat > /etc/systemd/system/skitrak-tomcat.service <<'UNIT'
[Unit]
Description=SkiTrak Tomcat ingest
After=network-online.target
Wants=network-online.target

[Service]
Type=forking
User=ec2-user
EnvironmentFile=/etc/skitrak/skitrak.env
ExecStart=/opt/tomcat9/bin/startup.sh
ExecStop=/opt/tomcat9/bin/shutdown.sh
Restart=on-failure
RestartSec=5
# Each POST holds a Tomcat thread until its publish confirm returns.
LimitNOFILE=200000

[Install]
WantedBy=multi-user.target
UNIT

cat > /etc/systemd/system/skitrak-consumer.service <<'UNIT'
[Unit]
Description=SkiTrak live leaderboard consumer
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=ec2-user
WorkingDirectory=/home/ec2-user/skitrak-consumer
EnvironmentFile=/etc/skitrak/skitrak.env
ExecStart=/usr/bin/java -XX:+UseZGC -XX:+ZGenerational -Xms2g -Xmx3g \
    -jar /home/ec2-user/skitrak-consumer/consumer.jar
Restart=on-failure
RestartSec=5
LimitNOFILE=200000

[Install]
WantedBy=multi-user.target
UNIT

cat > /etc/systemd/system/skitrak-analytics.service <<'UNIT'
[Unit]
Description=SkiTrak analytics writer and stats API
After=network-online.target docker.service
Wants=network-online.target

[Service]
Type=simple
User=ec2-user
WorkingDirectory=/home/ec2-user/skitrak/analytics
EnvironmentFile=/etc/skitrak/skitrak.env
ExecStart=/home/ec2-user/skitrak/analytics/.venv/bin/python \
    /home/ec2-user/skitrak/analytics/api.py
Restart=on-failure
RestartSec=5
LimitNOFILE=200000

[Install]
WantedBy=multi-user.target
UNIT

install -d /etc/skitrak
# A placeholder so the units are loadable in the baked image; configure-role.sh overwrites it.
touch /etc/skitrak/skitrak.env
chmod 600 /etc/skitrak/skitrak.env
systemctl daemon-reload

log "Done. Snapshot this instance as an AMI now."
printf 'Installed: Corretto %s, Tomcat %s, Docker + compose %s\n' \
    "${CORRETTO_MAJOR}" "${TOMCAT_VERSION}" "${COMPOSE_VERSION}"
