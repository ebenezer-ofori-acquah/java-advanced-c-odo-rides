# Odo Rides: Daily Driver Settlement

Starter repository for the **Java Advanced** applied lab. Read the lab brief
alongside this repository; it explains the business, what you must deliver, and how
your work is assessed.

## What this is

This project reads the day's trip logs and totals what each driver earned, at different
shares for standard and pool rides. The starter version had incorrect totals, worker
crashes, and file-reader leaks under concurrent load. This version addresses those
problems while keeping the earnings report unchanged.

## Running it

Plain Java, no external dependencies. You need JDK 21. Sample data is already in `data/`.

```bash
javac -d target/classes src/main/java/BatchTally.java

# run the job once and print the driver earnings (defaults to 8 threads)
java -cp target/classes BatchTally run
java -cp target/classes BatchTally run 4     # optional number of threads

# check the results over many runs against the known correct answer
# (default 200 runs on 16 threads)
java -cp target/classes BatchTally stress
java -cp target/classes BatchTally stress 500 8     # runs, then threads

# regenerate the sample data (optional; rewrites data/ and the expected answer)
java -cp target/classes BatchTally generate
```

Run `stress` first, before changing anything. It is your evidence: note how many runs
come out wrong, how many had a worker thread crash, and the count of log readers opened
and closed. Run it again after each fix.

## What to hand in

See the lab brief: DIAGNOSIS.md, committed before your first code change and using the
stress results as evidence; a corrected version that is right under load, with before and
after stress results; a short design rationale; and one improvement. You will talk
through your work in a live review.

## Design decisions

- Each worker builds totals for its own file. The main thread combines the results
  after all files finish. I chose this over having workers update shared totals, even
  with locks, because separate results avoid concurrent updates and are easier to check.
- Readers use try-with-resources, so they close when reading finishes or fails.
- The program checks each worker result and reports task errors or timeouts. It does
  not print partial totals as a successful settlement.
- Trip types are listed in an enum, and each type must provide its own settlement rule.
  The compiler requires that rule when a new enum type is added. Unknown trip names in
  a file are rejected instead of silently skipped.
- To add a delivery type, add its enum value and settlement rule, then add or update
  result fields, aggregation, report output, and tests if delivery needs new totals or
  notes. The new enum rule is enforced by the compiler; the other changes must be
  checked in tests.
- The earnings report keeps the same labels, order, and pesewas units.

## One improvement

The normal `run` command accepts an optional number of threads, such as `run 4`.
If no number is given, it uses 8. This lets the operator tune how many files are read
at the same time for the machine and workload. It can reduce settlement time on busy
days or avoid putting too much load on a smaller machine, without changing the code.

