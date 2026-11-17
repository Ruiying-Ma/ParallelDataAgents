sleep 1; ps -p "$pid"; echo "ps rc=$?"; tail -n 1 loop.log
