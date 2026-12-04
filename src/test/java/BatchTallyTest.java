import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class BatchTallyTest {

    @TempDir
    Path tempDirectory;

    @BeforeEach
    void resetReaderCounts() {
        BatchTally.READERS_OPENED.set(0);
        BatchTally.READERS_CLOSED.set(0);
    }

    @Test
    void calculatesStandardAndPoolEarningsInPesewas() throws Exception {
        Files.writeString(tempDirectory.resolve("trips.log"),
                "DRIVER_A,T1,STANDARD,101\n"
                        + "DRIVER_A,T2,POOL,101\n"
                        + "DRIVER_B,T3,STANDARD,1\n"
                        + "DRIVER_B,T4,POOL,1\n");

        BatchTally.TallyResult result = BatchTally.tally(tempDirectory, 2);

        assertEquals(Map.of("DRIVER_A", 150L, "DRIVER_B", 0L), result.driverTotals());
        assertEquals(102L, result.poolFares());
        assertEquals(150L, result.grandTotal());
        assertEquals(2, result.warnings().size());
        assertTrue(result.warnings().contains(
                "Pool trip T2 for DRIVER_A: fare 101, driver share 70%"));
        assertEquals(1, BatchTally.READERS_OPENED.get());
        assertEquals(1, BatchTally.READERS_CLOSED.get());
    }

    @Test
    void aggregatesManyFilesCorrectlyWithMultipleThreads() throws Exception {
        int fileCount = 30;
        int recordsPerFile = 60;
        for (int fileIndex = 0; fileIndex < fileCount; fileIndex++) {
            StringBuilder contents = new StringBuilder();
            for (int recordIndex = 0; recordIndex < recordsPerFile; recordIndex++) {
                contents.append("DRIVER_A,T")
                        .append(fileIndex).append('-').append(recordIndex)
                        .append(",STANDARD,100\n");
            }
            Files.writeString(tempDirectory.resolve("trips_" + fileIndex + ".log"), contents);
        }

        BatchTally.TallyResult result = BatchTally.tally(tempDirectory, 8);

        assertEquals(Map.of("DRIVER_A", 144_000L), result.driverTotals());
        assertEquals(144_000L, result.grandTotal());
        assertEquals(0L, result.poolFares());
        assertEquals(0, result.warnings().size());
        assertEquals(fileCount, BatchTally.READERS_OPENED.get());
        assertEquals(fileCount, BatchTally.READERS_CLOSED.get());
    }

    @Test
    void rejectsUnknownTripTypesAndClosesReader() throws Exception {
        Path file = tempDirectory.resolve("unknown.log");
        Files.writeString(file, "DRIVER_A,T1,DELIVERY,500\n");

        IOException error = assertThrows(IOException.class,
                () -> BatchTally.tally(tempDirectory, 2));

        assertTrue(error.getMessage().contains("unknown.log:1: Unknown trip type: DELIVERY"));
        assertEquals(1, BatchTally.READERS_OPENED.get());
        assertEquals(1, BatchTally.READERS_CLOSED.get());
    }

    @Test
    void rejectsInvalidFareWithFileAndLineContext() throws Exception {
        Path file = tempDirectory.resolve("invalid.log");
        Files.writeString(file, "DRIVER_A,T1,STANDARD,not-a-number\n");

        IOException error = assertThrows(IOException.class,
                () -> BatchTally.tally(tempDirectory, 1));

        assertTrue(error.getMessage().contains("invalid.log:1: Invalid fare: not-a-number"));
        assertEquals(1, BatchTally.READERS_OPENED.get());
        assertEquals(1, BatchTally.READERS_CLOSED.get());
    }

    @Test
    void matchesGoldenPerDriverTotalsForSampleData() throws Exception {
        Path dataDirectory = Path.of("data");
        BatchTally.Expected expected = BatchTally.readExpected(dataDirectory);
        Map<String, Long> expectedDriverTotals = Map.ofEntries(
                Map.entry("DRIVER_01", 2_603_875L),
                Map.entry("DRIVER_02", 2_803_056L),
                Map.entry("DRIVER_03", 2_679_341L),
                Map.entry("DRIVER_04", 2_558_225L),
                Map.entry("DRIVER_05", 2_557_303L),
                Map.entry("DRIVER_06", 2_698_367L),
                Map.entry("DRIVER_07", 2_757_141L),
                Map.entry("DRIVER_08", 2_688_590L),
                Map.entry("DRIVER_09", 2_898_213L),
                Map.entry("DRIVER_10", 2_478_303L),
                Map.entry("DRIVER_11", 2_619_945L),
                Map.entry("DRIVER_12", 2_618_707L));

        BatchTally.TallyResult result = BatchTally.tally(dataDirectory, 8);

        assertEquals(expectedDriverTotals, result.driverTotals());
        assertEquals(expected.grandTotal(), result.grandTotal());
        assertEquals(expected.poolFares(), result.poolFares());
        assertEquals(expected.poolNotes(), result.warnings().size());
    }
}
