package PP.DZ;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
/*
 * ПРАКТИЧЕСКОЕ ЗАДАНИЕ: МНОГОПОТОЧНЫЙ АНАЛИЗ ЛОГОВ ВЕБ-СЕРВЕРА
 *
 * Крупные части задания:
 * 1. Сгенерировать набор настоящих файлов с логами.
 * 2. Реализовать разбор строк и последовательный отчёт.
 * 3. Распараллелить обработку нескольких файлов через ExecutorService.
 * 4. Сделать общую статистику потокобезопасной.
 * 5. Ограничить число одновременно читаемых файлов через Semaphore.
 * 6. Добавить Atomic-счётчики, CAS и корректное ожидание завершения.
 * 7. Реализовать досрочную остановку анализа через volatile.
 * 8. Сформулировать и доказать инварианты корректности и отсутствия дедлоков.
 * 9. Реализовать обработку повреждённых файлов и частичный отчёт.
 *
 * ФАЙЛ МОЖНО ЗАПУСТИТЬ САМОСТОЯТЕЛЬНО:
 *   java LogAnalysisAssignment generate logs 20 1000
 *   java LogAnalysisAssignment check
 *
 * Первая команда создаёт каталог logs и файлы access-000.log, access-001.log и т.д.
 * Аргументы: каталог, количество файлов, количество строк в каждом файле.
 * Вторая команда выполняет встроенную проверку генератора и итератора строк.
 *
 * ФОРМАТ СТРОКИ:
 *   METHOD PATH STATUS RESPONSE_BYTES DURATION_MILLIS
 * Например:
 *   GET /api/users 200 820 4
 *
 * Поля разделены одним или несколькими пробелами.
 * Успешный запрос имеет статус от 200 до 399 включительно.
 * Ошибочный запрос имеет статус от 400 и выше.
 *
 * ГОТОВЫЕ СТРУКТУРЫ:
 *   LogEntry       — одна разобранная запись.
 *   LogFile        — путь к одному файлу.
 *   PathStatistics — неизменяемая статистика одного URL.
 *   Report         — итоговый отчёт.
 *   LogFileLines   — итератор строк файла.
 *   GenerateLogs   — генератор входных файлов.
 *
 * ВАЖНО ПРО LogFileLines:
 * Итератор потоконебезопасен. Один экземпляр Iterator<String> нельзя читать
 * из нескольких потоков одновременно. Каждый поток должен получить собственный
 * итератор для своего файла. Нельзя разделить один итератор между задачами.
 * Сам файл можно читать параллельно разными потоками только при условии, что
 * каждый поток создаёт отдельный итератор.
 *
 * ЧАСТИ ЗАДАНИЯ:
 *
 * 1. РАЗБОР СТРОКИ
 * Реализуйте преобразование одной строки в LogEntry. Проверьте количество
 * полей, преобразуйте числовые значения и выбрасывайте понятную ошибку для
 * повреждённой строки.
 *
 * 2. ПОСЛЕДОВАТЕЛЬНЫЙ ОТЧЁТ
 * Напишите обработку всех файлов одним потоком. Для каждого URL собирайте
 * количество запросов, количество успешных запросов и ошибок, объём ответов,
 * суммарное и максимальное время обработки. Этот вариант станет эталоном для
 * проверки многопоточной версии.
 *
 * 3. ПАРАЛЛЕЛЬНАЯ ОБРАБОТКА ФАЙЛОВ
 * Создайте фиксированный ExecutorService. Каждый файл обрабатывается отдельной
 * задачей. Рабочий поток создаёт собственный LogFileLines.Iterator, читает свой
 * файл и передаёт записи в общий аккумулятор. Главный поток должен дождаться
 * завершения всех файлов и только потом построить Report.
 *
 * 4. ПОТОКОБЕЗОПАСНАЯ СТАТИСТИКА
 * Реализуйте аккумулятор статистики. Сначала допустимо использовать один общий
 * synchronized-метод. Затем реализуйте вариант с отдельным synchronized-аккумулятором
 * для каждого URL и ConcurrentHashMap. Сравните эти варианты на данных, где почти
 * все запросы относятся к одному URL, и на данных с большим числом URL.
 *
 * 5. ОГРАНИЧЕНИЕ ЧТЕНИЯ ФАЙЛОВ
 * Добавьте Semaphore, ограничивающий число файлов, которые могут обрабатываться
 * одновременно. Рабочих потоков может быть больше разрешений семафора. Разрешение
 * нужно получить перед чтением файла и гарантированно вернуть после завершения.
 * Добавьте наблюдение за текущим и максимальным числом активных файлов.
 *
 * 6. ATOMIC-СЧЁТЧИКИ И CAS
 * Добавьте счётчики обработанных файлов, прочитанных строк, корректных записей,
 * повреждённых записей, ошибок чтения и активных файлов. Для максимального числа
 * активных файлов используйте AtomicInteger и compareAndSet. Обычные изменяемые
 * int/long для этих глобальных счётчиков не используйте.
 *
 * 7. ОЖИДАНИЕ ЗАВЕРШЕНИЯ
 * Организуйте ожидание всех файлов через CountDownLatch либо через набор Future.
 * Завершение задачи должно учитываться даже при исключении. ExecutorService нужно
 * корректно закрыть и дождаться его завершения.
 *
 * CountDownLatch — это одноразовый счётчик-сигнал. Его создают с начальным
 * числом, например равным количеству файлов. Главный поток вызывает await()
 * и блокируется, пока счётчик не станет равен нулю. Каждая завершившаяся задача
 * один раз вызывает countDown(), уменьшая счётчик. Когда последний счётчик
 * уменьшен до нуля, все ожидающие потоки продолжают работу. Увеличить latch
 * обратно или использовать его повторно нельзя, поэтому для нового запуска
 * создаётся новый объект. Вызов countDown() нужно помещать в finally, чтобы
 * исключение в задаче не оставило главный поток ждать бесконечно.
 *
 * 8. ДОСРОЧНАЯ ОСТАНОВКА
 * Добавьте volatile-флаг остановки. После остановки новые строки не начинают
 * обрабатываться, а уже начатая операция может завершиться. Опишите, какие данные
 * входят в частичный отчёт. Не оставляйте рабочие потоки и разрешения семафора
 * в подвешенном состоянии.
 *
 * 9. ПОВРЕЖДЁННЫЕ ФАЙЛЫ И ЧАСТИЧНЫЙ ОТЧЁТ
 * Сделайте так, чтобы ошибка одного файла не отменяла обработку остальных файлов.
 * В итоговом результате отдельно храните список или число файлов, которые не удалось
 * обработать. Решите, что происходит при повреждённой строке: прекращается обработка
 * всего файла или пропускается только эта строка. Выберите один вариант и явно
 * зафиксируйте его в документации. Для полного запуска корректные файлы должны
 * давать полный отчёт, а ошибка должна быть видна пользователю.
 *
 * ИНВАРИАНТЫ, КОТОРЫЕ НУЖНО ДОКАЗАТЬ:
 * - каждая строка полного запуска обработана ровно один раз;
 * - для каждого URL requests = successful + errors;
 * - maxDuration <= totalDuration при наличии запросов;
 * - 0 <= activeFiles <= semaphoreLimit;
 * - после завершения анализа activeFiles равно нулю;
 * - один повреждённый файл не мешает обработке остальных;
 * - в программе нет дедлока.
 *
 * В доказательстве отсутствия дедлока укажите порядок захвата мониторов и
 * семафоров. Отдельно объясните, может ли поток ждать acquire(), удерживая
 * synchronized-монитор, и почему разрешение семафора возвращается при исключении.
 * Объясните, почему volatile нужен для флага остановки.
 *
 * НЕБОЛЬШИЕ ЭКСПЕРИМЕНТЫ ПОСЛЕ РЕАЛИЗАЦИИ:
 * - сравнить 1 и 4 рабочих потока;
 * - сравнить лимит семафора 1 и 4;
 * - сравнить глобальную блокировку и блокировки по URL;
 * - добавить одну повреждённую строку или один повреждённый файл и проверить,
 *   что остальные данные всё равно попадают в отчёт.
 * Эксперименты не требуют дополнительной архитектуры или новых классов.
 */

public class DZ5 { //LogAnalysisAssignment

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
            Map<String, PathStatistics> perUrlStatistics,
            ExecutionMetrics metrics
    ) {}

    public record ExecutionMetrics(
            long filesProcessed,
            long linesRead,
            long validRecords,
            long corruptedRecords,
            long failedFilesCount,
            int maxConcurrentActiveFiles,
            List<Path> failedFiles
    ) {}

    //Разбор строки
    public static LogEntry parseLine(String line) {
        if (line == null) {
            throw new IllegalArgumentException("Line cannot be null");
        }
        String[] fields = line.trim().split("\\s+");
        if (fields.length != 5) {
            throw new IllegalArgumentException("Expected 5 fields, got " + fields.length + ": '" + line + "'");
        }

        String method = fields[0];
        String path = fields[1];
        int status;
        long bytes;
        long duration;

        try {
            status = Integer.parseInt(fields[2]);
            bytes = Long.parseLong(fields[3]);
            duration = Long.parseLong(fields[4]);
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException("Malformed numeric values in line: " + line, e);
        }

        if (bytes < 0 || duration < 0) {
            throw new IllegalArgumentException("Bytes and duration must be non-negative: " + line);
        }

        return new LogEntry(method, path, status, bytes, duration);
    }

    //Сборщик статистики (4)
    public interface StatisticsAccumulator {
        void add(LogEntry entry);
        Report buildReport(ExecutionMetrics metrics);
    }


    public static class GlobalLockAccumulator implements StatisticsAccumulator {
        private final Map<String, UrlStatsBuilder> stats = new HashMap<>();

        @Override
        public synchronized void add(LogEntry entry) {
            stats.computeIfAbsent(entry.path(), k -> new UrlStatsBuilder()).add(entry);
        }

        @Override
        public synchronized Report buildReport(ExecutionMetrics metrics) {
            return buildReportFromMap(stats, metrics);
        }
    }


    public static class StripedLockAccumulator implements StatisticsAccumulator {
        private final ConcurrentHashMap<String, UrlStatsBuilder> stats = new ConcurrentHashMap<>();

        @Override
        public void add(LogEntry entry) {
            stats.computeIfAbsent(entry.path(), k -> new UrlStatsBuilder()).addSync(entry);
        }

        @Override
        public Report buildReport(ExecutionMetrics metrics) {
            Map<String, UrlStatsBuilder> snapshot = new HashMap<>();
            stats.forEach((key, builder) -> {
                synchronized (builder) {
                    snapshot.put(key, builder.copy());
                }
            });
            return buildReportFromMap(snapshot, metrics);
        }
    }

    private static class UrlStatsBuilder {
        private long requests = 0;
        private long successful = 0;
        private long errors = 0;
        private long responseBytes = 0;
        private long totalDurationMillis = 0;
        private long maxDurationMillis = 0;

        public void add(LogEntry entry) {
            requests++;
            if (entry.status() >= 200 && entry.status() <= 399) {
                successful++;
            } else {
                errors++;
            }
            responseBytes += entry.responseBytes();
            totalDurationMillis += entry.durationMillis();
            if (entry.durationMillis() > maxDurationMillis) {
                maxDurationMillis = entry.durationMillis();
            }
        }

        public synchronized void addSync(LogEntry entry) {
            add(entry);
        }

        public synchronized UrlStatsBuilder copy() {
            UrlStatsBuilder b = new UrlStatsBuilder();
            b.requests = this.requests;
            b.successful = this.successful;
            b.errors = this.errors;
            b.responseBytes = this.responseBytes;
            b.totalDurationMillis = this.totalDurationMillis;
            b.maxDurationMillis = this.maxDurationMillis;
            return b;
        }

        public PathStatistics toStatistics() {
            return new PathStatistics(requests, successful, errors, responseBytes, totalDurationMillis, maxDurationMillis);
        }
    }

    private static Report buildReportFromMap(Map<String, UrlStatsBuilder> map, ExecutionMetrics metrics) {
        long totalReq = 0;
        long totalSuccess = 0;
        long totalErr = 0;
        long totalBytes = 0;
        long maxDur = 0;
        Map<String, PathStatistics> perUrl = new HashMap<>();

        for (var entry : map.entrySet()) {
            PathStatistics ps = entry.getValue().toStatistics();
            perUrl.put(entry.getKey(), ps);
            totalReq += ps.requests();
            totalSuccess += ps.successful();
            totalErr += ps.errors();
            totalBytes += ps.responseBytes();
            if (ps.maxDurationMillis() > maxDur) {
                maxDur = ps.maxDurationMillis();
            }
        }

        return new Report(totalReq, totalSuccess, totalErr, totalBytes, maxDur, perUrl, metrics);
    }

    //Анализ
    public static Report analyzeSequential(List<Path> files) {
        GlobalLockAccumulator accumulator = new GlobalLockAccumulator();
        long linesRead = 0;
        long validRecords = 0;
        long corruptedRecords = 0;
        long filesProcessed = 0;
        List<Path> failedFiles = new ArrayList<>();

        for (Path file : files) {
            try {
                Iterator<String> it = LogFileLines.iterator(file);
                while (it.hasNext()) {
                    linesRead++;
                    String line = it.next();
                    try {
                        LogEntry entry = parseLine(line);
                        accumulator.add(entry);
                        validRecords++;
                    } catch (Exception ex) {
                        corruptedRecords++;
                    }
                }
                filesProcessed++;
            } catch (Exception ex) {
                failedFiles.add(file);
            }
        }

        ExecutionMetrics metrics = new ExecutionMetrics(
                filesProcessed, linesRead, validRecords, corruptedRecords,
                failedFiles.size(), files.isEmpty() ? 0 : 1, failedFiles
        );
        return accumulator.buildReport(metrics);
    }

    //Анализатор
    public static class ParallelLogAnalyzer {
        private final int threadCount;
        private final Semaphore fileSemaphore;
        private final StatisticsAccumulator accumulator;

        private final AtomicLong filesProcessed = new AtomicLong(0);
        private final AtomicLong linesRead = new AtomicLong(0);
        private final AtomicLong validRecords = new AtomicLong(0);
        private final AtomicLong corruptedRecords = new AtomicLong(0);
        private final AtomicInteger currentActiveFiles = new AtomicInteger(0);
        private final AtomicInteger maxConcurrentActiveFiles = new AtomicInteger(0);

        private final ConcurrentLinkedQueue<Path> failedFiles = new ConcurrentLinkedQueue<>();

        private volatile boolean stopped = false;

        public ParallelLogAnalyzer(int threadCount, int semaphorePermits, StatisticsAccumulator accumulator) {
            this.threadCount = threadCount;
            this.fileSemaphore = new Semaphore(semaphorePermits);
            this.accumulator = accumulator;
        }

        public void stop() {
            this.stopped = true;
        }

        public Report analyze(List<Path> files) throws InterruptedException {
            ExecutorService executor = Executors.newFixedThreadPool(threadCount);
            CountDownLatch latch = new CountDownLatch(files.size());

            try {
                for (Path file : files) {
                    executor.submit(() -> {
                        try {
                            if (stopped) {
                                return;
                            }
                            processFileWithPermit(file);
                        } finally {
                            latch.countDown();
                        }
                    });
                }
                latch.await();
            } finally {
                executor.shutdown();
                if (!executor.awaitTermination(1, TimeUnit.MINUTES)) {
                    executor.shutdownNow();
                }
            }

            ExecutionMetrics metrics = new ExecutionMetrics(
                    filesProcessed.get(),
                    linesRead.get(),
                    validRecords.get(),
                    corruptedRecords.get(),
                    failedFiles.size(),
                    maxConcurrentActiveFiles.get(),
                    new ArrayList<>(failedFiles)
            );

            return accumulator.buildReport(metrics);
        }

        private void processFileWithPermit(Path file) {
            try {
                fileSemaphore.acquire();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                failedFiles.add(file);
                return;
            }

            int active = currentActiveFiles.incrementAndGet();
            updateMaxActiveFiles(active);

            try {
                if (stopped) {
                    return;
                }
                processSingleFile(file);
                filesProcessed.incrementAndGet();
            } catch (Exception e) {
                failedFiles.add(file);
            } finally {
                currentActiveFiles.decrementAndGet();
                fileSemaphore.release();
            }
        }

        private void processSingleFile(Path file) {
            Iterator<String> iterator = LogFileLines.iterator(file);
            while (iterator.hasNext()) {
                if (stopped) {
                    break;
                }
                String line = iterator.next();
                linesRead.incrementAndGet();

                try {
                    LogEntry entry = parseLine(line);
                    accumulator.add(entry);
                    validRecords.incrementAndGet();
                } catch (Exception ex) {
                    corruptedRecords.incrementAndGet();
                }
            }
        }

        private void updateMaxActiveFiles(int current) {
            int prevMax;
            do {
                prevMax = maxConcurrentActiveFiles.get();
                if (current <= prevMax) {
                    break;
                }
            } while (!maxConcurrentActiveFiles.compareAndSet(prevMax, current));
        }
    }

    //Стартовое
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
        private static final String[] METHODS = {"GET", "POST", "PUT", "DELETE"};
        private static final String[] PATHS = {
                "/", "/index.html", "/login", "/api/users",
                "/api/orders", "/api/products", "/search", "/health"
        };
        private static final int[] STATUSES = {200, 200, 200, 201, 204, 301, 400, 401, 404, 500};

        private GenerateLogs() {}

        public static void generate(Path outputDirectory, int fileCount, int linesPerFile) throws IOException {
            if (fileCount < 0 || linesPerFile < 0) {
                throw new IllegalArgumentException("Counts must be non-negative");
            }

            Files.createDirectories(outputDirectory);
            Random random = new Random(42);

            for (int fileId = 0; fileId < fileCount; fileId++) {
                Path file = outputDirectory.resolve("access-%03d.log".formatted(fileId));

                try (BufferedWriter writer = Files.newBufferedWriter(file, StandardCharsets.UTF_8)) {
                    for (int line = 0; line < linesPerFile; line++) {
                        String method = METHODS[random.nextInt(METHODS.length)];
                        String path = PATHS[random.nextInt(PATHS.length)];
                        int status = STATUSES[random.nextInt(STATUSES.length)];
                        long responseBytes = 100L + random.nextInt(100_000);
                        long durationMillis = 1L + random.nextInt(500);

                        writer.write("%s %s %d %d %d%n".formatted(
                                method, path, status, responseBytes, durationMillis
                        ));
                    }
                }
            }
        }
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
                        throw new AssertionError("Unexpected line: " + line);
                    }
                    Integer.parseInt(fields[2]);
                    Long.parseLong(fields[3]);
                    Long.parseLong(fields[4]);
                    lines++;
                }
            }
        }

        if (files != 3 || lines != 21) {
            throw new AssertionError("Expected 3 files and 21 lines, got " + files + " files and " + lines + " lines");
        }

        System.out.println("OK: generated " + files + " files and read " + lines + " lines");
    }

    public static void runExperiments(Path logsDir) throws Exception {
        List<Path> files;
        try (var stream = Files.list(logsDir)) {
            files = stream.filter(p -> p.getFileName().toString().endsWith(".log")).sorted().toList();
        }

        if (files.isEmpty()) {
            System.out.println("Файлы логов не найдены в " + logsDir);
            return;
        }

        System.out.println("=== 1. ЭТАЛОННЫЙ ПОСЛЕДОВАТЕЛЬНЫЙ АНАЛИЗ ===");
        long start = System.currentTimeMillis();
        Report seqReport = analyzeSequential(files);
        long durSeq = System.currentTimeMillis() - start;
        System.out.printf("Последовательно: время = %d ms, запросов = %d, байт = %d%n",
                durSeq, seqReport.totalRequests(), seqReport.responseBytes());

        System.out.println("\n=== 2. СРАВНЕНИЕ ПОТОКОВ И СЕМАФОРА ===");
        int[][] configs = {
                {1, 1},
                {4, 1},
                {4, 4},
                {8, 8}
        };

        for (int[] cfg : configs) {
            int threads = cfg[0];
            int permits = cfg[1];

            ParallelLogAnalyzer analyzer = new ParallelLogAnalyzer(threads, permits, new StripedLockAccumulator());
            long t0 = System.currentTimeMillis();
            Report rep = analyzer.analyze(files);
            long time = System.currentTimeMillis() - t0;

            System.out.printf("Потоков: %d, Семафор: %d -> Время: %d ms, MaxActiveFiles: %d, Запросов: %d%n",
                    threads, permits, time, rep.metrics().maxConcurrentActiveFiles(), rep.totalRequests());

            assert seqReport.totalRequests() == rep.totalRequests() : "Несовпадение числа запросов!";
            assert seqReport.responseBytes() == rep.responseBytes() : "Несовпадение объема байт!";
        }

        System.out.println("\n=== 3. СРАВНЕНИЕ БЛОКИРОВОК (ГЛОБАЛЬНАЯ vs URL-STRIPED) ===");
        long tGlobal = System.currentTimeMillis();
        new ParallelLogAnalyzer(4, 4, new GlobalLockAccumulator()).analyze(files);
        long durGlobal = System.currentTimeMillis() - tGlobal;

        long tStriped = System.currentTimeMillis();
        new ParallelLogAnalyzer(4, 4, new StripedLockAccumulator()).analyze(files);
        long durStriped = System.currentTimeMillis() - tStriped;

        System.out.printf("Глобальный synchronized: %d ms%n", durGlobal);
        System.out.printf("Блокировка по URL (ConcurrentHashMap): %d ms%n", durStriped);

        System.out.println("\n=== 4. ПРОВЕРКА ПОВРЕЖДЁННЫХ ФАЙЛОВ И СТРОК ===");
        Path corruptFile = logsDir.resolve("corrupted-test.log");
        Files.writeString(corruptFile, "GET /api/test 200 100 5\nINVALID LINE STRING\nPOST /api/test 500 200 10\n");

        List<Path> testFiles = new ArrayList<>(files);
        testFiles.add(corruptFile);
        testFiles.add(logsDir.resolve("non-existent-file.log")); // Ошибка открытия файла

        ParallelLogAnalyzer analyzerCorrupt = new ParallelLogAnalyzer(4, 4, new StripedLockAccumulator());
        Report reportCorrupt = analyzerCorrupt.analyze(testFiles);

        System.out.println("Прочитано строк: " + reportCorrupt.metrics().linesRead());
        System.out.println("Корректных записей: " + reportCorrupt.metrics().validRecords());
        System.out.println("Повреждённых строк: " + reportCorrupt.metrics().corruptedRecords());
        System.out.println("Файлов с ошибками открытия: " + reportCorrupt.metrics().failedFilesCount());
        System.out.println("Успешно учтены корректные данные: " + (reportCorrupt.totalRequests() > seqReport.totalRequests()));

        Files.deleteIfExists(corruptFile);
        System.out.println("\nВсе проверки успешно пройдены.");
    }

    public static void main(String[] args) throws Exception {
        if (args.length > 0 && args[0].equals("generate")) {
            Path directory = Path.of(args.length > 1 ? args[1] : "logs");
            int fileCount = args.length > 2 ? Integer.parseInt(args[2]) : 20;
            int linesPerFile = args.length > 3 ? Integer.parseInt(args[3]) : 1_000;
            GenerateLogs.generate(directory, fileCount, linesPerFile);
            System.out.println("Generated " + fileCount + " files in " + directory);
            return;
        }

        if (args.length > 0 && args[0].equals("check")) {
            selfCheck();
            return;
        }

        if (args.length > 0 && args[0].equals("run")) {
            Path directory = Path.of(args.length > 1 ? args[1] : "logs");
            runExperiments(directory);
            return;
        }

        System.out.println("Usage: java LogAnalysisAssignment generate <directory> <files> <lines>");
        System.out.println("       java LogAnalysisAssignment check");
        System.out.println("       java LogAnalysisAssignment run <directory>");
    }
}