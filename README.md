# Odo Rides: Daily Driver Settlement

Starter repository for the **Java Advanced** applied lab. Read the lab brief
alongside this repository; it explains the business, what you must deliver, and how
your work is assessed.

## What this is

This is the settlement job that reads the day's trip logs and totals what each driver earned, at different shares for standard and pool rides. It passes casual use, but under load it is unreliable: the totals are
sometimes wrong, now and then it crashes, and it leaks resources the longer it runs.
Your job is to work out why, fix it properly, and prove it is fixed, without changing
what it reports.

## Running it

Plain Java, no external dependencies. You need JDK 21. Sample data is already in `data/`.

```bash
javac -d target/classes src/main/java/BatchTally.java

# run the job once and print the driver earnings
java -cp target/classes BatchTally run

# reproduce the failures: runs the job many times and compares each result
# with the known correct answer (default 200 runs on 16 threads)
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

- Each worker reads one file and keeps its own totals and warnings. The main thread
  combines those results after the workers finish. This avoids workers changing the
  same totals at the same time.
- Each log reader is closed with try-with-resources, even if a file has a problem.
- The program checks every worker result. If a task fails or takes too long, the
  settlement reports an error instead of printing partial totals as if they were complete.
- Each trip type has its own settlement rule. An unknown type is reported as an error,
  and a new type must define a rule before it can be processed.
- The earnings report keeps the same labels, order, and pesewas units.

