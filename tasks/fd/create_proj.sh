#!/usr/bin/env bash
# Usage: ./new_project.sh <name> <duckdb_path> <target>
set -e

if [[ $# -lt 3 ]]; then
    echo "Usage: $0 <name> <duckdb_path> <target>"
    exit 1
fi

NAME="$1"
DUCKDB_PATH="$2"
TARGET="$3"

TIMESTAMP=$(date +"%y%m%d_%H%M")
FOLDER_NAME="${NAME}_${TIMESTAMP}"
DEST="$HOME/paragent_projects/${FOLDER_NAME}"

mkdir -p "$DEST"

cp -rp /home/ruiying/ParallelAgents/tasks/fd/task.md "$DEST/task.md"
sed -i "s/{{target}}/${TARGET}/g" "$DEST/task.md"
cp -rp "$DUCKDB_PATH" "$DEST/db.duckdb"
cp -rp /home/ruiying/ParallelAgents/duckloop/fd/duckloop.py "$DEST/duckloop.py"
cp -rp /home/ruiying/ParallelAgents/duckloop/fd/README.md "$DEST/duckloop_readme.md"

echo "Created: $DEST"
