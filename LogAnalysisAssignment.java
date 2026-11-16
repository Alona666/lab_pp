import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Queue;
import java.util.Random;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

public class LogAnalysisAssignment {

    public record LogEntry(
            String method,
            String path,
            int status,
            long responseBytes,
            long durationMillis
    ) {}

    public record LogFile(Path path) {}

    public record PathStatistics(
            long requests,
            long successful,
            long errors,
            long responseBytes,
            long totalDurationMillis,
            long maxDurationMillis
    ) {}

    public record Report(
            long totalRequests,
            long successfulRequests,
            long errorRequests,
            long responseBytes,
            long maxDurationMillis,
            long malformedLines,
            List<Path> failedFiles,
            boolean stopped
    ) {
        public Report {
            failedFiles = List.copyOf(failedFiles);
        }
    }

    public static final class StopFlag {
        private volatile boolean stopped;

        public void requestStop() {
            stopped = true;
        }

        public boolean isStopped() {
            return stopped;
        }
    }

    public static final class LogFileLines {
        private LogFileLines() {}

        public static Iterator<String> iterator(Path path) {
            try {
                BufferedReader reader = Files.newBufferedReader(path, StandardCharsets.UTF_8);

                return new Iterator<>() {
                    private String nextLine = readNext();
                    private boolean closed;

                    private String readNext() {
                        try {
                            String line = reader.readLine();
                            if (line == null) {
                                close();
                            }
                            return line;
                        } catch (IOException exception) {
                            close();
                            throw new RuntimeException("Cannot read " + path, exception);
                        }
                    }

                    private void close() {
                        if (closed) {
                            return;
                        }
                        closed = true;
                        try {
                            reader.close();
                        } catch (IOException exception) {
                            throw new RuntimeException("Cannot close " + path, exception);
                        }
                    }

                    @Override
                    public boolean hasNext() {
                        return nextLine != null;
                    }

                    @Override
                    public String next() {
                        if (nextLine == null) {
                            throw new NoSuchElementException();
                        }
                        String result = nextLine;
                        nextLine = readNext();
                        return result;
                    }
                };
            } catch (IOException exception) {
                throw new RuntimeException("Cannot open " + path, exception);
            }
        }
    }

    public static final class GenerateLogs {
        private static final String[] METHODS = {"GET", "POST", "PUT", "DELETE"
        };
        private static final String[] PATHS = {"/", "/index.html", "/login", "/api/users", "/api/orders", "/api/products", "/search", "/health"
        };
        private static final int[] STATUSES = {
                200, 200, 200, 201, 204,
                301, 400, 401, 404, 500
        };

        private GenerateLogs() {}

        public static void generate(
                Path outputDirectory,
                int fileCount,
                int linesPerFile
        ) throws IOException {
            if (fileCount < 0 || linesPerFile < 0) {
                throw new IllegalArgumentException("Counts must be non-negative");
            }

            Files.createDirectories(outputDirectory);
            Random random = new Random(42);

            for (int fileId = 0; fileId < fileCount; fileId++) {
                Path file = outputDirectory.resolve("access-%03d.log".formatted(fileId));

                try (BufferedWriter writer = Files.newBufferedWriter(
                        file,
                        StandardCharsets.UTF_8))
                {
                    for (int line = 0; line < linesPerFile; line++) {
                        String method =
                                METHODS[random.nextInt(METHODS.length)];
                        String path =
                                PATHS[random.nextInt(PATHS.length)];
                        int status =
                                STATUSES[random.nextInt(STATUSES.length)];
                        long responseBytes =
                                100L + random.nextInt(100_000);
                        long durationMillis =
                                1L + random.nextInt(500);

                        writer.write("%s %s %d %d %d%n".formatted(method, path, status, responseBytes, durationMillis)
                        );
                    }
                }
            }
        }
    }


    public static LogEntry parseLine(String line) {
        if (line == null) {
            throw new IllegalArgumentException("Line is null");
        }

        String trimmed = line.trim();
        if (trimmed.isEmpty()) {
            throw new IllegalArgumentException("Line is empty");
        }

        String[] fields = trimmed.split("\\s+");
        if (fields.length != 5) {
            throw new IllegalArgumentException("Expected 5 fields, got " + fields.length + ": " + line);
        }

        try {
            String method = fields[0];
            String path = fields[1];
            int status = Integer.parseInt(fields[2]);
            long responseBytes = Long.parseLong(fields[3]);
            long durationMillis = Long.parseLong(fields[4]);

            if (responseBytes < 0) {
                throw new IllegalArgumentException("Negative responseBytes: " + line);
            }
            if (durationMillis < 0) {
                throw new IllegalArgumentException("Negative durationMillis: " + line);
            }

            return new LogEntry(method, path, status, responseBytes, durationMillis);

        } catch (NumberFormatException exception) {
            throw new IllegalArgumentException("Invalid numeric field: " + line, exception);
        }
    }

    public static final class StatsAccumulator {
        private final ConcurrentHashMap<String, PathStats> byPath = new ConcurrentHashMap<>();

        public void add(LogEntry entry) {
            byPath.computeIfAbsent(entry.path(), ignored -> new PathStats()).add(entry);
        }

        public Report toReport(long malformedLines, List<Path> failedFiles, boolean stopped)
        {
            long totalRequests = 0;
            long successfulRequests = 0;
            long errorRequests = 0;
            long responseBytes = 0;
            long maxDurationMillis = 0;

            for (PathStats stats : byPath.values()) {
                PathStatistics snapshot = stats.snapshot();

                if (snapshot.requests()
                        != snapshot.successful() + snapshot.errors()) {
                    throw new AssertionError("Invariant broken: requests != successful + errors");
                }

                if (snapshot.requests() > 0
                        && snapshot.maxDurationMillis()
                        > snapshot.totalDurationMillis()) {
                    throw new AssertionError("Invariant broken: maxDuration > totalDuration");
                }

                totalRequests += snapshot.requests();
                successfulRequests += snapshot.successful();
                errorRequests += snapshot.errors();
                responseBytes += snapshot.responseBytes();
                maxDurationMillis = Math.max(
                        maxDurationMillis,
                        snapshot.maxDurationMillis()
                );
            }

            return new Report(totalRequests, successfulRequests, errorRequests, responseBytes, maxDurationMillis, malformedLines, failedFiles, stopped);
        }

        private static final class PathStats {
            private long requests;
            private long successful;
            private long errors;
            private long responseBytes;
            private long totalDurationMillis;
            private long maxDurationMillis;

            synchronized void add(LogEntry entry) {
                requests++;

                if (entry.status() >= 200 && entry.status() <= 399) {
                    successful++;
                } else {
                    errors++;
                }

                responseBytes += entry.responseBytes();
                totalDurationMillis += entry.durationMillis();
                maxDurationMillis = Math.max(maxDurationMillis, entry.durationMillis());
            }

            synchronized PathStatistics snapshot() {
                return new PathStatistics(requests, successful, errors, responseBytes, totalDurationMillis, maxDurationMillis);
            }
        }
    }

    public static Report analyzeSequential(Path directory) throws IOException {
        List<Path> files = listLogFiles(directory);
        StatsAccumulator accumulator = new StatsAccumulator();
        List<Path> failedFiles = new ArrayList<>();
        long malformedLines = 0;

        for (Path file : files) {
            try {
                Iterator<String> iterator = LogFileLines.iterator(file);

                while (iterator.hasNext()) {
                    String line = iterator.next();
                    try {
                        accumulator.add(parseLine(line));
                    } catch (IllegalArgumentException exception) {
                        malformedLines++;
                    }
                }
            } catch (RuntimeException exception) {
                failedFiles.add(file);
            }
        }

        return accumulator.toReport(malformedLines, failedFiles, false);
    }

    private static final class Counters {
        private final AtomicLong processedFiles = new AtomicLong();
        private final AtomicLong readLines = new AtomicLong();
        private final AtomicLong validEntries = new AtomicLong();
        private final AtomicLong malformedLines = new AtomicLong();
        private final AtomicLong readErrors = new AtomicLong();
        private final AtomicInteger activeFiles = new AtomicInteger();
        private final AtomicInteger maxActiveFiles = new AtomicInteger();
        private final Queue<Path> failedFiles = new ConcurrentLinkedQueue<>();
    }

    public static Report analyzeParallel(Path directory, int threadCount, int semaphoreLimit)
            throws IOException, InterruptedException {
        return analyzeParallel(directory, threadCount, semaphoreLimit, new StopFlag());
    }

    public static Report analyzeParallel(Path directory, int threadCount, int semaphoreLimit, StopFlag stopFlag)
            throws IOException, InterruptedException {
        if (threadCount <= 0) {
            throw new IllegalArgumentException("threadCount must be > 0");
        }
        if (semaphoreLimit <= 0) {
            throw new IllegalArgumentException("semaphoreLimit must be > 0");
        }

        List<Path> files = listLogFiles(directory);

        StatsAccumulator accumulator = new StatsAccumulator();
        Counters counters = new Counters();
        Semaphore semaphore = new Semaphore(semaphoreLimit);
        CountDownLatch latch = new CountDownLatch(files.size());

        ExecutorService executor = Executors.newFixedThreadPool(threadCount);

        try {
            for (Path file : files) {
                executor.submit(() -> processFile(file, accumulator, counters, semaphore, stopFlag, latch));
            }

            latch.await();
        } finally {
            executor.shutdown();
            if (!executor.awaitTermination(1, TimeUnit.MINUTES)) {
                executor.shutdownNow();
            }
        }

        return accumulator.toReport(counters.malformedLines.get(), new ArrayList<>(counters.failedFiles), stopFlag.isStopped()
        );
    }

    private static void processFile(
            Path file,
            StatsAccumulator accumulator,
            Counters counters,
            Semaphore semaphore,
            StopFlag stopFlag,
            CountDownLatch latch
    ) {
        boolean permitAcquired = false;
        boolean activeIncremented = false;

        try {
            while (!stopFlag.isStopped() && !permitAcquired) {
                permitAcquired = semaphore.tryAcquire(
                        50,
                        TimeUnit.MILLISECONDS
                );
            }

            if (!permitAcquired || stopFlag.isStopped()) {
                return;
            }

            int active = counters.activeFiles.incrementAndGet();
            activeIncremented = true;
            updateMaxActive(counters.maxActiveFiles, active);

            try {
                Iterator<String> iterator = LogFileLines.iterator(file);

                while (iterator.hasNext()) {
                    if (stopFlag.isStopped()) {
                        break;
                    }

                    String line = iterator.next();
                    counters.readLines.incrementAndGet();

                    if (stopFlag.isStopped()) {
                        break;
                    }

                    try {
                        LogEntry entry = parseLine(line);
                        accumulator.add(entry);
                        counters.validEntries.incrementAndGet();
                    } catch (IllegalArgumentException exception) {
                        counters.malformedLines.incrementAndGet();
                    }
                }
            } catch (RuntimeException exception) {
                counters.readErrors.incrementAndGet();
                counters.failedFiles.add(file);
            }
        } catch (InterruptedException exception) {
            Thread.currentThread().interrupt();
        } finally {
            if (activeIncremented) {
                counters.activeFiles.decrementAndGet();
            }
            if (permitAcquired) {
                semaphore.release();
            }

            counters.processedFiles.incrementAndGet();
            latch.countDown();
        }
    }

    private static void updateMaxActive(
            AtomicInteger maxActiveFiles,
            int candidate
    ) {
        while (true) {
            int current = maxActiveFiles.get();
            if (candidate <= current) {
                return;
            }
            if (maxActiveFiles.compareAndSet(current, candidate)) {
                return;
            }
        }
    }

    private static List<Path> listLogFiles(Path directory) throws IOException {
        try (var stream = Files.list(directory)) {
            return stream
                    .filter(Files::isRegularFile)
                    .filter(path -> path.getFileName()
                            .toString()
                            .endsWith(".log"))
                    .sorted()
                    .toList();
        }
    }

    private static void printReport(Report report) {
        System.out.println("totalRequests       = " + report.totalRequests());
        System.out.println("successfulRequests  = " + report.successfulRequests());
        System.out.println("errorRequests       = " + report.errorRequests());
        System.out.println("responseBytes       = " + report.responseBytes());
        System.out.println("maxDurationMillis   = " + report.maxDurationMillis());
        System.out.println("malformedLines      = " + report.malformedLines());
        System.out.println("failedFiles         = " + report.failedFiles());
        System.out.println("stopped             = " + report.stopped());
    }

    private static void selfCheck() throws IOException {
        Path directory = Files.createTempDirectory("log-assignment-");
        GenerateLogs.generate(directory, 3, 7);

        int files = 0;
        int lines = 0;

        try (var paths = Files.list(directory)) {
            for (Path path : paths.toList()) {
                files++;
                Iterator<String> iterator = LogFileLines.iterator(path);

                while (iterator.hasNext()) {
                    String line = iterator.next();
                    String[] fields = line.trim().split("\\s+");
                    if (fields.length != 5) {
                        throw new AssertionError(
                                "Unexpected line: " + line
                        );
                    }
                    Integer.parseInt(fields[2]);
                    Long.parseLong(fields[3]);
                    Long.parseLong(fields[4]);
                    lines++;
                }
            }
        }

        if (files != 3 || lines != 21) {
            throw new AssertionError(
                    "Expected 3 files and 21 lines, got "
                            + files + " files and " + lines + " lines"
            );
        }

        System.out.println(
                "OK: generated " + files
                        + " files and read " + lines + " lines"
        );
    }

    public static void main(String[] args) throws Exception {
        if (args.length > 0 && args[0].equals("generate")) {
            Path directory = Path.of(
                    args.length > 1 ? args[1] : "logs"
            );
            int fileCount = args.length > 2
                    ? Integer.parseInt(args[2])
                    : 20;
            int linesPerFile = args.length > 3
                    ? Integer.parseInt(args[3])
                    : 1_000;

            GenerateLogs.generate(
                    directory,
                    fileCount,
                    linesPerFile
            );

            System.out.println(
                    "Generated " + fileCount
                            + " files in " + directory
            );
            return;
        }

        if (args.length > 0 && args[0].equals("check")) {
            selfCheck();
            return;
        }

        if (args.length > 0 && args[0].equals("analyze")) {
            Path directory = Path.of(
                    args.length > 1 ? args[1] : "logs"
            );
            printReport(analyzeSequential(directory));
            return;
        }

        if (args.length > 0 && args[0].equals("parallel")) {
            Path directory = Path.of(
                    args.length > 1 ? args[1] : "logs"
            );
            int threads = args.length > 2
                    ? Integer.parseInt(args[2])
                    : 4;
            int semaphoreLimit = args.length > 3
                    ? Integer.parseInt(args[3])
                    : threads;

            printReport(analyzeParallel(
                    directory,
                    threads,
                    semaphoreLimit
            ));
            return;
        }

        System.out.println(
                "Usage: java LogAnalysisAssignment "
                        + "generate <directory> <files> <lines>"
        );
        System.out.println(
                "       java LogAnalysisAssignment check"
        );
        System.out.println(
                "       java LogAnalysisAssignment analyze <directory>"
        );
        System.out.println(
                "       java LogAnalysisAssignment parallel "
                        + "<directory> <threads> <semaphoreLimit>"
        );
    }
}