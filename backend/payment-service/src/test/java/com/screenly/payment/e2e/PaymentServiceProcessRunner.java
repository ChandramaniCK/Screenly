package com.screenly.payment.e2e;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Launches compiled sibling Spring Boot microservices as isolated child JVMs for live multi-service E2E tests.
 */
final class PaymentServiceProcessRunner implements AutoCloseable {

    private static final Pattern STARTED_PORT_PATTERN =
            Pattern.compile("(?:Tomcat|Netty) started on port (\\d+)");
    private static final int MAX_LOG_LINES = 300;
    private static final Duration STARTUP_TIMEOUT = Duration.ofSeconds(75);

    private final Process process;
    private final int port;
    private final Path argFile;
    private final Thread shutdownHook;
    private final Deque<String> logs;

    private PaymentServiceProcessRunner(
            Process process,
            int port,
            Path argFile,
            Thread shutdownHook,
            Deque<String> logs
    ) {
        this.process = process;
        this.port = port;
        this.argFile = argFile;
        this.shutdownHook = shutdownHook;
        this.logs = logs;
    }

    static PaymentServiceProcessRunner start(
            String moduleDirName,
            String mainClass,
            Map<String, String> environmentOverrides
    ) {
        Path backendRoot = resolveBackendRoot();
        Path moduleDir = backendRoot.resolve(moduleDirName);
        Path classesDir = moduleDir.resolve("target").resolve("classes");
        Path classpathFile = moduleDir.resolve("target").resolve("runtime-classpath.txt");

        if (!Files.isDirectory(classesDir) || !Files.isRegularFile(classpathFile)) {
            throw new IllegalStateException("Missing compiled classes or runtime-classpath.txt for " + moduleDirName);
        }

        String classpath = buildClasspath(classesDir, classpathFile);
        Path argFile;
        try {
            argFile = Files.createTempFile("screenly-pay-e2e-" + moduleDirName + "-", ".args");
            argFile.toFile().deleteOnExit();
            String escapedCp = classpath.replace('\\', '/').replace("\"", "\\\"");
            Files.writeString(argFile, "-cp\n\"" + escapedCp + "\"\n", StandardCharsets.UTF_8);
        } catch (IOException ex) {
            throw new IllegalStateException("Failed creating JVM argfile for " + moduleDirName, ex);
        }

        ProcessBuilder pb = new ProcessBuilder(
                resolveJavaBinary(), "-Xmx512m", "@" + argFile.toAbsolutePath(), mainClass
        );
        pb.directory(backendRoot.toFile());
        pb.redirectErrorStream(true);
        pb.environment().put("SERVER_PORT", "0");
        pb.environment().putAll(environmentOverrides);

        Process started;
        try {
            started = pb.start();
        } catch (IOException ex) {
            deleteQuietly(argFile);
            throw new IllegalStateException("Failed starting process for " + moduleDirName, ex);
        }

        Deque<String> logs = new ConcurrentLinkedDeque<>();
        AtomicInteger discoveredPort = new AtomicInteger(-1);
        Thread readerThread = new Thread(() -> {
            try (BufferedReader reader = new BufferedReader(
                    new InputStreamReader(started.getInputStream(), StandardCharsets.UTF_8))) {
                String line;
                while ((line = reader.readLine()) != null) {
                    logs.addLast(line);
                    while (logs.size() > MAX_LOG_LINES) {
                        logs.pollFirst();
                    }
                    if (discoveredPort.get() < 0) {
                        Matcher matcher = STARTED_PORT_PATTERN.matcher(line);
                        if (matcher.find()) {
                            discoveredPort.compareAndSet(-1, Integer.parseInt(matcher.group(1)));
                        }
                    }
                }
            } catch (IOException ignored) {
                // Stream closes on shutdown
            }
        }, "pay-e2e-log-" + moduleDirName);
        readerThread.setDaemon(true);
        readerThread.start();

        Thread hook = new Thread(() -> destroyProcess(started, argFile), "pay-e2e-shutdown-" + moduleDirName);
        Runtime.getRuntime().addShutdownHook(hook);

        int boundPort = awaitHealthy(moduleDirName, started, discoveredPort, logs);
        return new PaymentServiceProcessRunner(started, boundPort, argFile, hook, logs);
    }

    int getPort() {
        return port;
    }

    String getBaseUrl() {
        return "http://127.0.0.1:" + port;
    }

    String getRecentLogs() {
        return String.join("\n", logs);
    }

    @Override
    public void close() {
        try {
            Runtime.getRuntime().removeShutdownHook(shutdownHook);
        } catch (IllegalStateException ignored) {
            // Shutdown in progress
        }
        destroyProcess(process, argFile);
    }

    private static int awaitHealthy(
            String moduleDirName,
            Process process,
            AtomicInteger discoveredPort,
            Deque<String> logs
    ) {
        HttpClient httpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build();
        Instant deadline = Instant.now().plus(STARTUP_TIMEOUT);
        while (Instant.now().isBefore(deadline)) {
            if (!process.isAlive()) {
                throw new IllegalStateException(moduleDirName + " exited prematurely (" + process.exitValue()
                        + "). Logs:\n" + String.join("\n", logs));
            }
            int candidatePort = discoveredPort.get();
            if (candidatePort > 0) {
                try {
                    HttpRequest req = HttpRequest.newBuilder()
                            .uri(URI.create("http://127.0.0.1:" + candidatePort + "/actuator/health"))
                            .timeout(Duration.ofSeconds(2))
                            .GET()
                            .build();
                    HttpResponse<String> resp = httpClient.send(req, HttpResponse.BodyHandlers.ofString());
                    if (resp.statusCode() == 200 && resp.body() != null && resp.body().contains("\"UP\"")) {
                        return candidatePort;
                    }
                } catch (Exception ignored) {
                    // Retry until deadline
                }
            }
            try {
                Thread.sleep(250);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                destroyProcess(process, null);
                throw new IllegalStateException("Interrupted waiting for " + moduleDirName, ex);
            }
        }
        destroyProcess(process, null);
        throw new IllegalStateException("Timed out waiting for " + moduleDirName + " health check. Logs:\n"
                + String.join("\n", logs));
    }

    private static String buildClasspath(Path classesDir, Path classpathFile) {
        String rawDependencies;
        try {
            rawDependencies = Files.readString(classpathFile, StandardCharsets.UTF_8).trim();
        } catch (IOException ex) {
            throw new IllegalStateException("Failed reading runtime-classpath.txt", ex);
        }
        String pathSeparator = System.getProperty("path.separator");
        List<String> entries = new ArrayList<>();
        entries.add(classesDir.toAbsolutePath().toString());
        if (!rawDependencies.isEmpty()) {
            for (String entry : rawDependencies.split(Pattern.quote(pathSeparator))) {
                String trimmed = entry.trim();
                if (!trimmed.isEmpty()) {
                    entries.add(trimmed);
                }
            }
        }
        return String.join(pathSeparator, entries);
    }

    private static Path resolveBackendRoot() {
        Path current = Path.of("").toAbsolutePath().normalize();
        if (Files.isDirectory(current.resolve("payment-service")) && Files.isRegularFile(current.resolve("pom.xml"))) {
            return current;
        }
        if (current.getFileName() != null && "payment-service".equals(current.getFileName().toString())) {
            return current.getParent();
        }
        Path nested = current.resolve("backend");
        if (Files.isDirectory(nested.resolve("payment-service"))) {
            return nested;
        }
        throw new IllegalStateException("Cannot resolve Screenly backend root directory from " + current);
    }

    private static String resolveJavaBinary() {
        String javaHome = System.getProperty("java.home");
        String exe = System.getProperty("os.name").toLowerCase().contains("win") ? "java.exe" : "java";
        return Path.of(javaHome, "bin", exe).toString();
    }

    private static void destroyProcess(Process process, Path argFile) {
        if (process != null && process.isAlive()) {
            process.destroy();
            try {
                if (!process.waitFor(5, java.util.concurrent.TimeUnit.SECONDS)) {
                    process.destroyForcibly();
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                process.destroyForcibly();
            }
        }
        deleteQuietly(argFile);
    }

    private static void deleteQuietly(Path file) {
        if (file != null) {
            try {
                Files.deleteIfExists(file);
            } catch (IOException ignored) {
                // Ignore
            }
        }
    }
}
