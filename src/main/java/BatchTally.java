import java.io.BufferedReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

public class BatchTally {

    static final int FILES = 150;
    static final int RECORDS_PER_FILE = 60;
    static final Path DATA = Paths.get("data");
    private static final long TASK_TIMEOUT_MINUTES = 1;

    static final AtomicInteger READERS_OPENED = new AtomicInteger();
    static final AtomicInteger READERS_CLOSED = new AtomicInteger();

    public static void main(String[] args) throws Exception {
        String command = args.length == 0 ? "run" : args[0];
        switch (command) {
            case "run" -> new BatchTally().runOnce(
                    args.length > 1 ? Integer.parseInt(args[1]) : 8);
            case "stress" -> stress(
                    args.length > 1 ? Integer.parseInt(args[1]) : 200,
                    args.length > 2 ? Integer.parseInt(args[2]) : 16);
            case "generate" -> generate();
            default -> throw new IllegalArgumentException("Unknown command: " + command);
        }
    }

    static TallyResult tally(int threads) throws IOException, InterruptedException, TimeoutException {
        if (threads < 1) {
            throw new IllegalArgumentException("Thread count must be at least 1");
        }

        List<Path> files = listData();
        List<Callable<FileResult>> tasks = new ArrayList<>(files.size());
        for (Path file : files) {
            tasks.add(() -> processFile(file));
        }

        ExecutorService executor = Executors.newFixedThreadPool(threads);
        try {
            List<Future<FileResult>> futures =
                    executor.invokeAll(tasks, TASK_TIMEOUT_MINUTES, TimeUnit.MINUTES);
            Map<String, Long> totals = new HashMap<>();
            Set<String> warnings = new HashSet<>();
            long poolFares = 0;

            for (int i = 0; i < futures.size(); i++) {
                Future<FileResult> future = futures.get(i);
                if (future.isCancelled()) {
                    throw new TimeoutException("Timed out while processing " + files.get(i));
                }

                FileResult fileResult;
                try {
                    fileResult = future.get();
                } catch (ExecutionException e) {
                    throw taskFailure(files.get(i), e.getCause());
                }

                for (Map.Entry<String, Long> entry : fileResult.driverTotals().entrySet()) {
                    totals.merge(entry.getKey(), entry.getValue(), Math::addExact);
                }
                poolFares = Math.addExact(poolFares, fileResult.poolFares());
                warnings.addAll(fileResult.warnings());
            }

            long grandTotal = 0;
            for (long driverTotal : totals.values()) {
                grandTotal = Math.addExact(grandTotal, driverTotal);
            }
            return new TallyResult(Map.copyOf(totals), poolFares, Set.copyOf(warnings), grandTotal);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw e;
        } finally {
            executor.shutdownNow();
            try {
                if (!executor.awaitTermination(TASK_TIMEOUT_MINUTES, TimeUnit.MINUTES)) {
                    throw new IllegalStateException("File workers did not stop after cancellation");
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw e;
            }
        }
    }

    private static IOException taskFailure(Path file, Throwable cause) {
        if (cause instanceof IOException ioException) {
            return new IOException("Could not process " + file + ": " + ioException.getMessage(), ioException);
        }
        return new IOException("Task failed while processing " + file, cause);
    }

    private static FileResult processFile(Path file) throws IOException {
        Map<String, Long> driverTotals = new HashMap<>();
        Set<String> warnings = new HashSet<>();
        long poolFares = 0;
        long lineNumber = 0;

        try (BufferedReader reader = openLog(file)) {
            String line;
            while ((line = reader.readLine()) != null) {
                lineNumber++;
                String[] fields = line.split(",", -1);
                if (fields.length != 4 || fields[0].isBlank() || fields[1].isBlank()) {
                    throw invalidRecord(file, lineNumber, "Expected driver, trip, type, and fare");
                }

                TripType type;
                try {
                    type = TripType.valueOf(fields[2]);
                } catch (IllegalArgumentException e) {
                    throw invalidRecord(file, lineNumber, "Unknown trip type: " + fields[2], e);
                }

                long fare;
                try {
                    fare = Long.parseLong(fields[3]);
                } catch (NumberFormatException e) {
                    throw invalidRecord(file, lineNumber, "Invalid fare: " + fields[3], e);
                }
                if (fare < 0) {
                    throw invalidRecord(file, lineNumber, "Fare cannot be negative");
                }

                try {
                    TripSettlement settlement = type.settle(fields[1], fields[0], fare);
                    driverTotals.merge(fields[0], settlement.driverEarnings(), Math::addExact);
                    poolFares = Math.addExact(poolFares, settlement.poolFareContribution());
                    if (settlement.warning() != null) {
                        warnings.add(settlement.warning());
                    }
                } catch (ArithmeticException e) {
                    throw invalidRecord(file, lineNumber, "Fare or total exceeds the supported range", e);
                }
            }
        }

        return new FileResult(Map.copyOf(driverTotals), poolFares, Set.copyOf(warnings));
    }

    private static IOException invalidRecord(Path file, long lineNumber, String message) {
        return new IOException(file + ":" + lineNumber + ": " + message);
    }

    private static IOException invalidRecord(
            Path file, long lineNumber, String message, Exception cause) {
        return new IOException(file + ":" + lineNumber + ": " + message, cause);
    }

    private static BufferedReader openLog(Path file) throws IOException {
        BufferedReader source = Files.newBufferedReader(file, StandardCharsets.UTF_8);
        READERS_OPENED.incrementAndGet();
        return new BufferedReader(source) {
            private final AtomicBoolean closed = new AtomicBoolean();

            @Override
            public void close() throws IOException {
                if (closed.compareAndSet(false, true)) {
                    try {
                        super.close();
                    } finally {
                        READERS_CLOSED.incrementAndGet();
                    }
                } else {
                    super.close();
                }
            }
        };
    }

    private static List<Path> listData() throws IOException {
        List<Path> files = new ArrayList<>();
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(DATA, "*.log")) {
            for (Path file : stream) {
                files.add(file);
            }
        }
        files.sort(Comparator.naturalOrder());
        return files;
    }

    private void runOnce(int threads) throws IOException, InterruptedException, TimeoutException {
        TallyResult result = tally(threads);
        System.out.println("Earnings per driver (pesewas):");
        new TreeMap<>(result.driverTotals()).forEach(
                (driver, amount) -> System.out.println("  " + driver + ": " + amount));
        System.out.println("Pool fares collected: " + result.poolFares()
                + " (" + result.warnings().size() + " pool trips)");
        System.out.println("Total paid to drivers: " + result.grandTotal());
    }

    private static void stress(int runs, int threads) throws Exception {
        if (runs < 1) {
            throw new IllegalArgumentException("Run count must be at least 1");
        }
        if (threads < 1) {
            throw new IllegalArgumentException("Thread count must be at least 1");
        }

        Expected expected = readExpected();
        READERS_OPENED.set(0);
        READERS_CLOSED.set(0);
        int wrong = 0;
        int failed = 0;
        int shown = 0;

        for (int run = 0; run < runs; run++) {
            try {
                TallyResult result = tally(threads);
                boolean bad = result.grandTotal() != expected.grandTotal()
                        || result.poolFares() != expected.poolFares()
                        || result.warnings().size() != expected.poolNotes();
                if (bad) {
                    wrong++;
                    if (shown++ < 10) {
                        System.out.println("run " + run + ": grand " + result.grandTotal()
                                + " (expected " + expected.grandTotal() + "), pool fares "
                                + result.poolFares() + " (expected " + expected.poolFares()
                                + "), pool settlement notes " + result.warnings().size()
                                + " (expected " + expected.poolNotes() + ")");
                    }
                }
            } catch (Exception e) {
                wrong++;
                failed++;
                if (shown++ < 10) {
                    System.out.println("run " + run + ": failed: " + e.getMessage());
                }
            }
        }

        System.out.println("--- " + runs + " runs on " + threads + " threads: " + wrong
                + " wrong, " + failed + " failed, " + (runs - wrong) + " correct");
        System.out.println("--- log readers opened: " + READERS_OPENED.get()
                + ", closed: " + READERS_CLOSED.get());
    }

    private static Expected readExpected() throws IOException {
        String[] fields = Files.readString(DATA.resolve("EXPECTED.txt"), StandardCharsets.UTF_8)
                .trim()
                .split(",", -1);
        if (fields.length != 3) {
            throw new IOException("Expected.txt must contain grand total, pool fares, and pool note count");
        }
        try {
            return new Expected(
                    Long.parseLong(fields[0]),
                    Long.parseLong(fields[1]),
                    Integer.parseInt(fields[2]));
        } catch (NumberFormatException e) {
            throw new IOException("Expected.txt contains an invalid number", e);
        }
    }

    private static void generate() throws IOException {
        Files.createDirectories(DATA);
        try (DirectoryStream<Path> stream = Files.newDirectoryStream(DATA, "*.log")) {
            for (Path file : stream) {
                Files.delete(file);
            }
        }

        Random random = new Random(42);
        long expectedGrand = 0;
        long expectedPoolFares = 0;
        Set<String> expectedWarnings = new HashSet<>();

        for (int fileIndex = 0; fileIndex < FILES; fileIndex++) {
            StringBuilder contents = new StringBuilder();
            int hour = fileIndex % 15 + 6;

            for (int recordIndex = 0; recordIndex < RECORDS_PER_FILE; recordIndex++) {
                String driver = String.format("DRIVER_%02d", random.nextInt(12) + 1);
                String trip = String.format("T%03d-%02d", fileIndex + 1, recordIndex + 1);
                long fare = 1500 + random.nextInt(6000);

                if (random.nextInt(14) == 0) {
                    contents.append(driver).append(',').append(trip)
                            .append(",POOL,").append(fare).append('\n');
                    expectedGrand += fare * 70 / 100;
                    expectedPoolFares += fare;
                    expectedWarnings.add(TripType.POOL.settle(trip, driver, fare).warning());
                } else {
                    contents.append(driver).append(',').append(trip)
                            .append(",STANDARD,").append(fare).append('\n');
                    expectedGrand += fare * 80 / 100;
                }
            }
            Files.writeString(
                    DATA.resolve(String.format("trips_%03d_h%02d.log", fileIndex + 1, hour)),
                    contents,
                    StandardCharsets.UTF_8);
        }

        Files.writeString(
                DATA.resolve("EXPECTED.txt"),
                expectedGrand + "," + expectedPoolFares + "," + expectedWarnings.size() + "\n",
                StandardCharsets.UTF_8);
        System.out.println("Generated " + FILES + " files. Expected: grand total "
                + expectedGrand + ", pool fares " + expectedPoolFares + ", "
                + expectedWarnings.size() + " pool settlement notes.");
    }

    private enum TripType {
        STANDARD {
            @Override
            TripSettlement settle(String tripId, String driverId, long fare) {
                return new TripSettlement(percent(fare, 80), 0, null);
            }
        },
        POOL {
            @Override
            TripSettlement settle(String tripId, String driverId, long fare) {
                String warning = "Pool trip " + tripId + " for " + driverId + ": fare "
                        + fare + ", driver share 70%";
                return new TripSettlement(percent(fare, 70), fare, warning);
            }
        };

        abstract TripSettlement settle(String tripId, String driverId, long fare);

        private static long percent(long fare, int percent) {
            long whole = Math.multiplyExact(fare / 100, percent);
            long fraction = (fare % 100) * percent / 100;
            return Math.addExact(whole, fraction);
        }
    }

    private record TripSettlement(long driverEarnings, long poolFareContribution, String warning) {}

    private record FileResult(
            Map<String, Long> driverTotals, long poolFares, Set<String> warnings) {}

    private record TallyResult(
            Map<String, Long> driverTotals, long poolFares, Set<String> warnings, long grandTotal) {}

    private record Expected(long grandTotal, long poolFares, int poolNotes) {}
}
