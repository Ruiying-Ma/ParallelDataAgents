for i in 1 2 3; do sleep 2; echo "probe $i:"; tail -n 1 loop.log; done
