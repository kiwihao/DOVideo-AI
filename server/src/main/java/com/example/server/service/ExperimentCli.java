package com.example.server.service;

import com.example.server.dto.AnalysisResult;
import com.example.server.dto.VideoContext;
import com.example.server.service.ClaimReviewService.Strategy;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.cfg.JsonNodeFeature;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.net.URI;
import java.nio.file.Files;
import java.nio.file.InvalidPathException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.TimeUnit;

/** Standalone entry point. Never starts Spring, loads application keys or modifies production checkpoints. */
public final class ExperimentCli {
    static final ObjectMapper JSON = new ObjectMapper().findAndRegisterModules()
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);

    private ExperimentCli() {}

    public static void main(String[] args) throws Exception {
        if (args.length < 3 || args.length > 5) throw new IllegalArgumentException(
                "review|report|ingest|ablation input.json output.json [--live [previous-review.json]]");
        String command = args[0];
        if (!List.of("review", "report", "ingest", "ablation").contains(command)) {
            throw new IllegalArgumentException("Unknown command");
        }
        Path input;
        Path output;
        Path previous;
        try {
            input = Path.of(args[1]);
            output = Path.of(args[2]);
            previous = args.length == 5 ? Path.of(args[4]) : null;
        } catch (InvalidPathException e) {
            throw failure("arguments", e);
        }
        boolean live = args.length >= 4 && args[3].equals("--live");
        if ((!live && args.length > 3)
                || ((command.equals("report") || command.equals("ingest")) && (!live || previous != null))
                || (command.equals("ablation") && previous != null)) {
            throw new IllegalArgumentException("report/ingest require explicit --live; ablation takes optional --live only");
        }
        if (Files.exists(output)) throw new IllegalArgumentException("Use a new output path");
        String stage = command;
        try {
            if (command.equals("ingest")) {
                LocalVideoExperiment.ingest(input, output);
                return;
            }
            Object result = switch (command) {
                case "review" -> review(input, live, previous);
                case "ablation" -> ablation(input, live);
                default -> LocalVideoExperiment.report(input);
            };
            stage += "-output";
            writeResult(output, result);
        } catch (Exception e) {
            throw failure(stage, e);
        }
    }

    static AblationReport ablation(Path input, boolean live) throws Exception {
        AblationRunner runner = new AblationRunner(JSON);
        return live ? runner.runLocalLive(input) : runner.runScripted(input);
    }

    private static IllegalArgumentException failure(String stage, Exception error) {
        return new IllegalArgumentException("Experiment failed at " + stage + " (" + error.getClass().getSimpleName() + ")");
    }

    static void writeResult(Path output, Object result) throws Exception {
        Files.write(output, JSON.writerWithDefaultPrettyPrinter().writeValueAsBytes(result),
                StandardOpenOption.CREATE_NEW);
    }

    private static String sha256(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }

    record Case(String id, VideoContext context, AnalysisResult report, Integer claimIndex,
                List<String> manualIds, boolean failed) {
        List<Strategy> groups() {
            return ClaimReviewService.fitsFull(context)
                    ? List.of(Strategy.E0, Strategy.FULL) : List.of(Strategy.E0, Strategy.E1, Strategy.E2);
        }

        String fingerprint() throws Exception {
            return sha256(JSON.writeValueAsBytes(List.of(context, report, claimIndex)));
        }

        boolean needsManualEvidence() {
            return failed && manualIds != null && !manualIds.isEmpty();
        }
    }

    record Run(String id, String question, String claim, String fingerprint, String inputSha256,
               String baseInputFingerprint, Strategy strategy, String model, String promptVersion,
               int requests, long elapsedMs, ClaimReviewService.Result result,
               String prompt, String raw, Integer httpStatus) {
        Run bindInput(String inputDigest) {
            return new Run(id, question, claim, fingerprint, inputDigest, baseInputFingerprint, strategy,
                    model, promptVersion, requests, elapsedMs, result, prompt, raw, httpStatus);
        }
    }

    static List<Run> review(Path input, boolean live, Path previous) throws Exception {
        byte[] inputBytes = Files.readAllBytes(input);
        var inputTree = JSON.reader().with(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY).readTree(inputBytes);
        List<Case> cases = JSON.convertValue(inputTree, new TypeReference<>() {});
        if (cases == null || cases.isEmpty() || cases.size() > 12) {
            throw new IllegalArgumentException("Expected 1–12 cases");
        }
        var ids = new HashSet<String>();
        var runs = new ArrayList<Run>();
        for (Case c : cases) {
            if (c == null || c.id() == null || c.id().isBlank() || !ids.add(c.id())
                    || c.context() == null || c.report() == null || c.claimIndex() == null) {
                throw new IllegalArgumentException("Invalid or duplicate case");
            }
        }
        if (live && previous == null && cases.stream().anyMatch(Case::needsManualEvidence)) {
            throw new IllegalArgumentException("Live E3 requires the previous base review");
        }
        String model = live ? require("P0_MODEL") : "NO_MODEL";
        String url = live ? localUrl("P0_BASE_URL") : null;
        String inputDigest = sha256(inputBytes);
        // E3 accepts edits to these fields only. Sort object keys so formatting does not block a follow-up.
        inputTree.forEach(node -> ((ObjectNode) node).remove(List.of("manualIds", "failed")));
        String baseFingerprint = sha256(JSON.writer().with(JsonNodeFeature.WRITE_PROPERTIES_SORTED)
                .writeValueAsBytes(inputTree));
        // An E3 follow-up cannot silently run E0–E2 again, or pair a new claim with old results.
        if (previous != null) {
            List<Run> prior = JSON.readValue(previous.toFile(), new TypeReference<>() {});
            if (prior == null || prior.isEmpty() || prior.getFirst() == null) {
                throw new IllegalArgumentException("Missing prior experiment");
            }
            String priorDigest = prior.getFirst().inputSha256();
            if (priorDigest == null || !priorDigest.matches("[0-9a-f]{64}")) {
                throw new IllegalArgumentException("Prior experiment has no input digest");
            }
            for (Case c : cases) {
                String caseFingerprint = c.fingerprint();
                for (Strategy group : c.groups()) {
                    Run r = prior.stream().filter(row -> row != null && c.id().equals(row.id()) && row.strategy() == group)
                            .findFirst().orElseThrow(() -> new IllegalArgumentException("Missing prior experiment row"));
                    if (!caseFingerprint.equals(r.fingerprint()) || !priorDigest.equals(r.inputSha256())
                            || !baseFingerprint.equals(r.baseInputFingerprint()) || !model.equals(r.model())
                            || !ClaimReviewService.PROMPT_VERSION.equals(r.promptVersion())
                            || r.requests() < 0 || r.requests() > 1) {
                        throw new IllegalArgumentException("Incompatible prior experiment");
                    }
                    runs.add(r.bindInput(inputDigest));
                }
            }
            if (runs.size() != prior.size()) throw new IllegalArgumentException("Unexpected prior rows");
        }
        for (Case c : cases) {
            if (previous == null) {
                for (Strategy group : c.groups()) {
                    runs.add(run(c, group, model, url, inputDigest, baseFingerprint));
                }
            }
            if (c.needsManualEvidence()) {
                runs.add(run(c, Strategy.E3, model, url, inputDigest, baseFingerprint));
            }
        }
        return runs;
    }

    private static Run run(Case c, Strategy strategy, String model, String url, String inputDigest,
                           String baseFingerprint) throws Exception {
        OneShotReviewModel gateway = url == null ? null : new OneShotReviewModel(url, model, key());
        long start = System.nanoTime();
        var result = new ClaimReviewService(gateway).review(
                c.context(), c.report(), c.claimIndex(), strategy, c.manualIds());
        long elapsed = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start);
        String claim = c.claimIndex() < 0 || c.claimIndex() >= c.report().conclusions().size()
                ? null : c.report().conclusions().get(c.claimIndex());
        return new Run(c.id(), c.context().userGoal(), claim, c.fingerprint(), inputDigest, baseFingerprint, strategy, model,
                ClaimReviewService.PROMPT_VERSION,
                gateway == null ? 0 : gateway.requests(), elapsed, result,
                gateway == null ? null : gateway.prompt(), gateway == null ? null : gateway.raw(),
                gateway == null ? null : gateway.httpStatus());
    }

    static String key() {
        return System.getenv().getOrDefault("P0_API_KEY", "local");
    }

    static String require(String name) {
        String value = System.getenv(name);
        if (value == null || value.isBlank()) throw new IllegalArgumentException("Missing " + name);
        return value;
    }

    static String localUrl(String name) {
        String value = require(name).replaceAll("/+$", "");
        URI uri = URI.create(value);
        if (!"127.0.0.1".equals(uri.getHost()) || !"http".equals(uri.getScheme())
                || uri.getUserInfo() != null || uri.getQuery() != null || uri.getFragment() != null) {
            throw new IllegalArgumentException(name + " must be an HTTP loopback endpoint");
        }
        return value;
    }
}
