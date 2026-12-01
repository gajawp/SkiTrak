#!/usr/bin/env bash
# Build the SkiTrak artifacts locally and copy the ones a given role needs.
#
#   ./sync-host.sh --host 54.1.2.3 --role ingest
#   ./sync-host.sh --host 54.1.2.4 --role data,consumer
#
# Run from the repository root. Build output is reused if it is already present;
# pass --rebuild to force a clean package.

set -euo pipefail

KEY="${SKITRAK_KEY:-$HOME/Desktop/Courses/DistributedSystems/cs6650-lab1-key.pem}"
HOST=""
ROLES=""
REBUILD=0

while [ $# -gt 0 ]; do
    case "$1" in
        --host)    HOST="$2"; shift 2 ;;
        --role)    ROLES="$2"; shift 2 ;;
        --key)     KEY="$2"; shift 2 ;;
        --rebuild) REBUILD=1; shift ;;
        *) echo "Unknown argument: $1" >&2; exit 1 ;;
    esac
done

[ -n "$HOST" ]  || { echo "--host is required." >&2; exit 1; }
[ -n "$ROLES" ] || { echo "--role is required." >&2; exit 1; }
[ -r "$KEY" ]   || { echo "Key not readable: $KEY" >&2; exit 1; }

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$ROOT"

has_role() { case ",$ROLES," in *",$1,"*) return 0 ;; *) return 1 ;; esac; }
ssh_to()   { ssh -i "$KEY" -o StrictHostKeyChecking=accept-new "ec2-user@$HOST" "$@"; }
copy_to()  { scp -q -i "$KEY" -o StrictHostKeyChecking=accept-new "$@"; }

WAR="server-v2/target/ski-servlet-v2-1.0-SNAPSHOT.war"
JAR="consumer/target/consumer-1.0-SNAPSHOT.jar"

# Every host needs the role configurator, whatever its role.
copy_to deployment/ec2/configure-role.sh "ec2-user@$HOST:/home/ec2-user/configure-role.sh"
ssh_to 'chmod +x /home/ec2-user/configure-role.sh'

build() {
    local pom="$1" artifact="$2" goal="$3"
    if [ "$REBUILD" -eq 1 ] || [ ! -f "$artifact" ]; then
        echo "Building $artifact"
        mvn -q -f "$pom" $goal
    fi
}

if has_role ingest; then
    build server-v2/pom.xml "$WAR" "clean package -DskipTests"
    echo "Deploying WAR to $HOST"
    # Tomcat must not be mid-deploy when the file lands.
    ssh_to 'sudo systemctl stop skitrak-tomcat 2>/dev/null || true'
    copy_to "$WAR" "ec2-user@$HOST:/tmp/ski-servlet.war"
    ssh_to 'sudo rm -rf /opt/tomcat9/webapps/ski-servlet /opt/tomcat9/webapps/ski-servlet.war \
            && sudo mv /tmp/ski-servlet.war /opt/tomcat9/webapps/ski-servlet.war \
            && sudo chown ec2-user:ec2-user /opt/tomcat9/webapps/ski-servlet.war'
fi

if has_role consumer; then
    build consumer/pom.xml "$JAR" "clean package -DskipTests"
    echo "Deploying consumer JAR to $HOST"
    ssh_to 'sudo systemctl stop skitrak-consumer 2>/dev/null || true'
    copy_to "$JAR" "ec2-user@$HOST:/home/ec2-user/skitrak-consumer/consumer.jar"
fi

if has_role data; then
    echo "Deploying analytics writer and schema to $HOST"
    ssh_to 'sudo systemctl stop skitrak-analytics 2>/dev/null || true'
    copy_to consumer-v3/api.py consumer-v3/db.py consumer-v3/store.py consumer-v3/worker.py \
        "ec2-user@$HOST:/home/ec2-user/skitrak/analytics/"
    copy_to database/compose.yaml database/schema.sql database/monitoring.sql \
        "ec2-user@$HOST:/home/ec2-user/skitrak/database/"
fi

if has_role broker; then
    echo "Deploying broker compose file to $HOST"
    copy_to deployment/compose.yaml "ec2-user@$HOST:/home/ec2-user/skitrak/deployment/"
fi

if has_role client; then
    echo "Deploying load client to $HOST"
    mvn -q -f client-part2/pom.xml clean compile
    copy_to -r client-part2/target/classes "ec2-user@$HOST:/home/ec2-user/skitrak/client/"
fi

echo "Synced role(s) '${ROLES}' to ${HOST}."
