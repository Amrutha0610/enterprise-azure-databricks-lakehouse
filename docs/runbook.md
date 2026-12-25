# Runbook and troubleshooting

## Daily operation

`lakehouse run` loads new files and refreshes what changed. It returns a non-zero exit code if any
step fails. Every step is safe to repeat, so the first response to a temporary failure is to run it
again. Run only one pipeline at a time per lakehouse.

```bash
lakehouse query sql/operations.sql    # step outcomes, rule failures, rejected files
```

## When a run fails

| Error | Meaning | What to do |
|---|---|---|
| `QualityGateError` | Too many invalid rows in a batch. Silver was not changed. | Look at `ops.quarantine` for the shared reason. Fix the contract if the source changed on purpose. If the source is wrong, see below. |
| `ReconciliationError` | Gold does not add up to Silver. | Run `lakehouse run --stage gold --full-refresh`. If it still fails, look for duplicate keys in `silver.products` or overlapping intervals in `silver.customers`. |
| Change feed files are missing | A consumer fell further behind than the `VACUUM` retention. | Delete that consumer's row in `ops.watermarks` and run again. It restarts from the snapshot. |

### A bad batch that must not be loaded
The file is already in Bronze, so the gate stops every later run until this is resolved:

1. Put the corrected file in the landing zone. It may have the same name.
2. Delete the bad rows from the entity's Bronze table, using the file path relative to the landing
   zone: ``DELETE FROM delta.`<root>/bronze/orders` WHERE _source_file = 'orders/2025-01-06/x.json'``
3. If the corrected file has a different name, remove the bad file from the landing zone so it is
   not loaded again.
4. Run again. Silver ignores the deleted rows.

### A rejected file
The run succeeds without it and records it in `ops.rejected_files`. It is checked again on every
run, so it loads on its own once the file is replaced or the contract is changed.

### Quarantined rows
Rows are not retried. The source resends them with a higher `change_seq`, and they load normally.

## Common changes

**Add a column:** add a `Column(..., nullable=True, optional=True)` to the entity in
`contracts.py`. Silver gains it on the next run. Rows loaded earlier keep NULL until the source
sends them again.

**Add a rule:** add a `Rule` with a SQL predicate that is true for good rows. It applies to new
rows only.

**Rebuild Gold:** `lakehouse run --stage gold --full-refresh`

## Local setup problems

| Symptom | Fix |
|---|---|
| `JAVA_GATEWAY_EXITED` or `Unable to locate a Java Runtime` | Install Java 17 and check `java -version`. |
| First run waits for a long time | Spark is downloading the Delta libraries from Maven Central. They are cached in `~/.ivy2`. |
| `Java heap space`, or the process is killed | Close other programs, or set `LAKEHOUSE_DRIVER_MEMORY=1g`. |
| Errors about `winutils` or `HADOOP_HOME` | You are running on Windows directly. Use WSL2 with Ubuntu. |
| Very slow on WSL | Keep the project in the Linux file system (`~/`), not under `/mnt/c`. |
| `ConfigError: 'landing' is not set` | With `--env azure`, pass `--landing` and `--root` or set the environment variables. |
