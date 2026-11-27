# MongoDB off-host backup cron job

The initial job creates a compressed `mongodump` archive of `metricsdb.metrics`
through the fixed cutoff `2026-11-26T23:59:59Z`. It includes the entire cutoff
second and uses the next UTC midnight as the exclusive boundary. The job copies
the archive, a SHA-256 file, and a small manifest to
`~/MongoDB_BACKUP_NO_DELETE` on the remote SSH server.

After remote checksum verification succeeds, the job writes the cutoff to its
own `last_exported.txt`. While the cutoff is fixed, subsequent runs skip it
once it has been verified. This collection-filtered archive uses no oplog.

Backups are timestamped in UTC. This job has **no pruning or remote deletion
logic**. Capacity and retention should therefore be monitored separately.

## Set up

From the repository root:

```bash
cd scripts/mongodb_backup_cronjob
cp backup.conf.example backup.conf
chmod 600 backup.conf
```

The example `backup.conf` targets `goncalo@145.100.131.14`. With a bare host,
`cronjob.sh` reads the SSH username from `MCA4_USER` in `backup.conf`.
Set `REMOTE_SSH_TARGET` to `user@host` to override that username. The SSH user must be able to
authenticate non-interactively with `~/.ssh/id_rsa`. The remote host needs
`sha256sum`; the MongoDB host needs Docker Compose, `ssh`, `scp`, `flock`, and
`sha256sum`. `mongodump` is run inside the repository's MongoDB 7 container.
On the first connection, OpenSSH records this IP's host key; subsequent host-key
changes are rejected.

Run it once manually before scheduling it:

```bash

nohup ./scripts/mongodb_backup_cronjob/cronjob.sh \
  </dev/null >"$HOME/mongodb_backup_nohup.log" 2>&1 &
echo "Backup PID: $!"

tail -n 0 -f scripts/mongodb_backup_cronjob/logs/mongodb_backup.log
```

On success, the remote directory contains one set like:

```text
mongodb-20261127T010000Z.archive.gz
mongodb-20261127T010000Z.archive.gz.sha256
mongodb-20261127T010000Z.archive.gz.manifest.txt
```

The script validates the SHA-256 locally and again on the remote host. To
verify an older backup manually on the remote host:

```bash
cd ~/MongoDB_BACKUP_NO_DELETE
sha256sum -c mongodb-20261127T010000Z.archive.gz.sha256
```

## Crontab

Use the absolute checkout path so cron does not depend on its working
directory. This runs daily at 01:00 in the server's local timezone:

```cron
0 1 * * * /home/ubuntu/GreenDIGIT-WP6-CIM-KPI-Pipeline/scripts/mongodb_backup_cronjob/cronjob.sh
```

The cron-safe wrapper writes to
`scripts/mongodb_backup_cronjob/logs/mongodb_backup.log`. It also uses a lock,
so a slow backup cannot overlap the following day's run.

## Recovery smoke test

A checksum proves that the transferred archive is byte-for-byte intact. A
periodic restore test is still necessary to prove recoverability. Restore into
an isolated MongoDB instance, never into the live replica set:

```bash
mongorestore --uri='mongodb://ISOLATED_TEST_HOST:27017' \
  --archive=mongodb-YYYYMMDDTHHMMSSZ.archive.gz --gzip
```

