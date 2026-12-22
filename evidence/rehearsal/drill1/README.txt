SELF-RUN REHEARSAL of drill 1 by the author, 2026-12-22. Not an instructor drill.
Real stack (all volumes wiped first), a live 8-minute feed (cohort_1, 160 files, 12,607 rows), the real job, a real kill -9.
The person recovering (the author) followed runbook.md section 5, and was watching, so the time from alert to first action is shorter than a real on-call person's would be.

Kill command (run inside the Spark container; it fires the moment a batch is planned but not finished, so it always lands mid-batch):
  cd /opt/kloudkart/checkpoints/shopper_stream
  while :; do p=$(ls offsets | grep -E "^[0-9]+$" | sort -n | tail -1); c=$(ls commits | grep -E "^[0-9]+$" | sort -n | tail -1)
    if [ "$p" != "$c" ]; then pkill -9 -f stream_events.py; break; fi; sleep 0.1; done
Files: timeline.log (every step, UTC), kill_moment.txt, job_before_restart.log (job log copied at runbook step 2), reconcile.txt (scripts/reconcile.py --truth truth.json), incident_batches.txt, alert_log.txt (alert container), truth.json (generator manifest).
