# Odo Rides: Daily Driver Settlement

A Java command-line application that reads daily trip logs and reports driver earnings
for standard and pool rides. Amounts are reported in pesewas. Sample input files are
provided in `data/`.

## Running and testing

The application requires JDK 21 and has no runtime dependencies. Maven is required
to run the JUnit tests.

```shell
# compile and run tests
mvn test

# compile the application manually
javac -d target/classes src/main/java/BatchTally.java

# settle the sample logs (default: 8 worker threads)
java -cp target/classes BatchTally run
java -cp target/classes BatchTally run 4

# check expected aggregate results repeatedly (defaults: 200 runs, 16 threads)
java -cp target/classes BatchTally stress
java -cp target/classes BatchTally stress 500 8

# regenerate sample logs and data/EXPECTED.txt
java -cp target/classes BatchTally generate
```

The stress command checks the aggregate earnings total, pool fares, pool settlement
note count, and reader open/close balance on each run. The JUnit suite also verifies
known per-driver totals for the sample data. The `generate` command replaces the
existing `*.log` files and `EXPECTED.txt` in `data/`.

## Design decisions

- Each worker calculates local results for one log file. The calling thread merges
  completed results, avoiding concurrent updates to shared totals.
- Log readers use try-with-resources. Processing failures and timeouts are surfaced
  instead of returning a partial settlement report.
- Trip types provide explicit settlement rules. The compiler requires each enum
  constant to implement that rule, but it does not enforce updates to aggregation,
  report output, or tests when a new trip type is introduced; those changes must be
  made and verified separately.
- Invalid records and unsupported trip types fail with file and line context. The
  report retains its existing labels, order, and pesewas units.


## Improvement: Configurable worker concurrency
The run command accepts an optional worker count and defaults to 8. This lets operators tune the fixed thread pool for the machine and workload: use fewer workers on resource-constrained systems or adjust concurrency when processing larger batches. It offers operational control without changing settlement rules or rebuilding the application; the earnings and report format remain unchanged.