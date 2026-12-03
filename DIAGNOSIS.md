# Odo Rides diagnosis

## Baseline results

The following shows the output from running the program:

- `stress` (200 runs, 16 threads): all 200 runs were wrong; 24 runs had a worker crash; 0 runs were correct. The program opened 30,000 log readers and closed 0.
- `stress 500 8`: all 500 runs were wrong; 72 runs had a worker crash; 0 runs were correct. The program opened 75,000 log readers and closed 0.
- `EXPECTED.txt` gives the expected results: 31,961,066 pesewas in driver earnings, 2,916,834 pesewas in pool fares, and 662 pool settlement notes.
- In the default stress output, one run paid 23,714,468 pesewas, counted 2,266,292 pesewas in pool fares, and recorded 444 notes.
- The single `run` output also shows `ConcurrentModificationException` errors in `addWarning`. It still prints totals after those errors.

## What is broken and why it matters

1. **Driver earnings can be lost.** All worker threads share a normal `HashMap`. Each worker reads a driver's total, adds earnings, then writes the new total. If two workers do this at once, one can overwrite the other's update. The result depends on timing, which explains why totals differ between runs. Drivers may be paid too little.
2. **Pool fare totals can be lost.** Workers also update the shared `poolFares` number without protection. Two workers can overwrite each other's changes. The stress output shows pool fares below the expected amount in some runs, although some runs show the expected amount.
3. **Workers can crash while adding warnings.** The warning list is a normal `ArrayList`. One worker may be reading it while another changes it. The output confirms that this can cause `ConcurrentModificationException`. The error ends that worker's file task, so the rest of that file is not processed. This can lower earnings and pool totals too.
4. **Log readers are not closed.** The code opens a reader for each file but does not close it. The test output confirms that none of the opened readers are closed. The README also warns that the job leaks resources over time. The brief says that the job starts failing to read files. The shown test output does not capture a file-open failure, but the code catches and prints read errors instead of stopping the settlement. A file that cannot be read could therefore be left out of the totals.

## Which failures vary, and which do not

The stress summaries show wrong results in every run in both test configurations. The amounts and the number of worker crashes vary between runs. The shared updates and list access depend on thread timing.

The reader leak is consistent: the output shows 0 readers closed in both tests. When this leak causes file-open failures depends on the system and how long the job runs; the provided output does not show that failure happening.

## Most dangerous defect

Wrong driver earnings are the biggest risk. The business needs correct payouts, and the stress output shows wrong totals in every run. A worker crash can also stop part of a file from being counted, while the program still prints totals.

## Adding another trip type

The sample data and stress tests cover standard and pool rides only. They do not test deliveries. The current code handles `STANDARD` and `POOL`; another type would not match either condition and would be skipped. This is a risk visible in the code.
