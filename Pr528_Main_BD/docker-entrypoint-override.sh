
echo #!/bin/bash > docker-entrypoint-override.sh
echo set -e >> docker-entrypoint-override.sh
echo cd /app >> docker-entrypoint-override.sh
echo python3 -m uvicorn main:app --host 0.0.0.0 --port 8000 ^&^& >> docker-entrypoint-override.sh
echo exec /usr/local/bin/docker-entrypoint.sh "$@" >> docker-entrypoint-override.sh