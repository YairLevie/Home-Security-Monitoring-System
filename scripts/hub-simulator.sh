#!/bin/bash
# Run the HubSimulator against localhost:9090 (Nginx → HubTcpServer)
# Usage: ./scripts/hub-simulator.sh [host] [port]
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
JAR="$DIR/../code/target/hsms-1.0-SNAPSHOT.jar"

if [ ! -f "$JAR" ]; then
  echo "JAR not found — building..."
  (cd "$DIR/../code" && mvn package -DskipTests -q)
fi

exec java -cp "$JAR" \
  -Dloader.main=code.simulator.HubSimulator \
  org.springframework.boot.loader.launch.PropertiesLauncher "$@"
