package com.screenly.booking.e2e;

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
 * Starts a sibling Spring Boot microservice as an isolated child JVM process using
 * compiled module classes and Maven-resolved runtime dependencies, discovers its
 * dynamically bound HTTP port, and waits for {@code /actuator/health} readiness.
 */
public final class ServiceProcessRunner implements AutoCloseable {

    private static final Pattern STARTED_PORT_PATTERN =
            Pattern.compile("(?:Tomcat|Netty) started on port (\\d+)");
    private static final int MAX_LOG_LINES = 300;
    private static final Duration STARTUP_TIMEOUT = Duration.ofSeconds(75);

    private final String serviceName;
    private final Process process;
    private final int port;
    private final Deque<String> recentLogs = new ConcurrentLinkedDeque<>();
    private final Path argFile;
    private final Thread shutdownHook;

    private ServiceProcessRunner(
            String serviceName,
            Process process,
            int port,
            Path argFile,
            Thread shutdownHook
    ) {
        this.serviceName = serviceName;
        this.process = process;
        this.port = port;
        this.argFile = argFile;
        this.shutdownHook = shutdownHook;
    }

    public static ServiceProcessRunner start(
            String moduleDirName,
            String mainClass,
            Map<String, String> environmentOverrides,
            List<String> extraJvmArgs
    ) {
        Path backendRoot = resolveBackendRoot();
        Path moduleDir = backendRoot.resolve(moduleDirName);
        Path classesDir = moduleDir.resolve("target").resolve("classes");
        Path classpathFile = moduleDir.resolve("target").resolve("runtime-classpath.txt");

        if (!Files.isDirectory(classesDir) || !Files.isRegularFile(classpathFile)) {
            throw new IllegalStateException("Missing compiled classes or runtime-classpath.txt for module "
                    + moduleDirName + ". Run 'mvn -f backend/pom.xml test-compile' first.");
        }

        String classpath = buildClasspath(classesDir, classpathFile);
        Path argFile;
        try {
            argFile = Files.createTempFile("screenly-e2e-" + moduleDirName + "-", ".args");
            argFile.toFile().deleteOnExit();
            String escapedCp = classpath.replace('\\', '/').replace("\"", "\\\"");
            Files.writeString(argFile, "-cp\n\"" + escapedCp + "\"\n", StandardCharsets.UTF_8);
        } catch (IOException ex) {
            throw new IllegalStateException("Failed creating JVM argfile for " + moduleDirName, ex);
        }

        List<String> command = new ArrayList<>();
        command.add(resolveJavaBinary());
        command.add("-Xmx512m");
        command.addAll(extraJvmArgs);
        command.add("@" + argFile.toAbsolutePath());
        command.add(mainClass);

        ProcessBuilder pb = new ProcessBuilder(command);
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
                // Stream closes when child process stops.
            }
        }, "e2e-log-" + moduleDirName);
        readerThread.setDaemon(true);
        readerThread.start();

        Thread hook = new Thread(() -> destroyProcess(started, argFile), "e2e-shutdown-" + moduleDirName);
        Runtime.getRuntime().addShutdownHook(hook);

        int boundPort = awaitHealthy(moduleDirName, started, discoveredPort, logs);
        return new ServiceProcessRunner(moduleDirName, started, boundPort, argFile, hook);
    }

    private static int awaitHealthy(
            String moduleDirName,
            Process process,
            AtomicInteger discoveredPort,
            Deque<String> logs
    ) {
        HttpClient httpClient = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(2))
                .build();
        Instant deadline = Instant.now().plus(STARTUP_TIMEOUT);
        while (Instant.now().isBefore(deadline)) {
            if (!process.isAlive()) {
                throw new IllegalStateException(moduleDirName + " exited prematurely with code "
                        + process.exitValue() + ". Logs:\n" + String.join("\n", logs));
            }
            int candidatePort = discoveredPort.get();
            if (candidatePort > 0) {
                try {
                    HttpRequest request = HttpRequest.newBuilder()
                            .uri(URI.create("http://127.0.0.1:" + candidatePort + "/actuator/health"))
                            .timeout(Duration.ofSeconds(2))
                            .GET()
                            .build();
                    HttpResponse<String> response = httpClient.send(request, HttpResponse.BodyHandlers.ofString());
                    if (response.statusCode() == 200 && response.body().contains("\"UP\"")) {
                        return candidatePort;
                    }
                } catch (Exception ignored) {
                    // Retry until deadline.
                }
            }
            try {
                Thread.sleep(200);
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                destroyProcess(process, null);
                throw new IllegalStateException("Interrupted while waiting for " + moduleDirName + " startup", ex);
            }
        }
        destroyProcess(process, null);
        throw new IllegalStateException(moduleDirName + " did not become healthy within "
                + STARTUP_TIMEOUT + ". Logs:\n" + String.join("\n", logs));
    }

    public int getPort() {
        return port;
    }

    public String getBaseUrl() {
        return "http://127.0.0.1:" + port;
    }

    @Override
    public void close() {
        try {
            Runtime.getRuntime().removeShutdownHook(shutdownHook);
        } catch (IllegalStateException ignored) {
            // Shutdown already in progress.
        }
        destroyProcess(process, argFile);
    }

    private static void destroyProcess(Process process, Path argFile) {
        if (process != null && process.isAlive()) {
            process.destroy();
            try {
                if (!process.waitFor(5, java.util.concurrent.TimeUnit.SECONDS)) {
                    process.destroyForcibly();
                    process.waitFor(5, java.util.concurrent.TimeUnit.SECONDS);
                }
            } catch (InterruptedException ex) {
                Thread.currentThread().interrupt();
                process.destroyForcibly();
            }
        }
        deleteQuietly(argFile);
    }

    private static void deleteQuietly(Path path) {
        if (path != null) {
            try {
                Files.deleteIfExists(path);
            } catch (IOException ignored) {
                // Best-effort cleanup.
            }
        }
    }

    private static String buildClasspath(Path classesDir, Path classpathFile) {
        try {
            String resolved = Files.readString(classpathFile, StandardCharsets.UTF_8).trim();
            if (resolved.isEmpty()) {
                return classesDir.toAbsolutePath().toString();
            }
            return classesDir.toAbsolutePath() + java.io.File.pathSeparator + resolved;
        } catch (IOException ex) {
            throw new IllegalStateException("Unable to read classpath file " + classpathFile, ex);
        }
    }

    private static Path resolveBackendRoot() {
        Path cwd = Path.of("").toAbsolutePath().normalize();
        if (Files.isRegularFile(cwd.resolve("pom.xml")) && Files.isDirectory(cwd.resolve("api-gateway"))) {
            return cwd;
        }
        if (cwd.getFileName() != null && "booking-service".equals(cwd.getFileName().toString())) {
            Path parent = cwd.getParent();
            if (parent != null && Files.isDirectory(parent.resolve("api-gateway"))) {
                return parent;
            }
        }
        Path backendCandidate = cwd.resolve("backend");
        if (Files.isDirectory(backendCandidate.resolve("api-gateway"))) {
            return backendCandidate;
        }
        throw new IllegalStateException("Could not locate backend root directory from " + cwd);
    }

    private static String resolveJavaBinary() {
        Path javaBin = Path.of(System.getProperty("java.home"), "bin", "java");
        Path windowsExe = Path.of(System.getProperty("java.home"), "bin", "java.exe");
        if (Files.isExecutable(windowsExe)) {
            return windowsExe.toAbsolutePath().toString();
        }
        return javaBin.toAbsolutePath().toString();
    }
}
