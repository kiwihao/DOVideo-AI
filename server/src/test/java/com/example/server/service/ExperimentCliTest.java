package com.example.server.service;

import com.example.server.dto.AnalysisResult;
import com.example.server.dto.VideoContext;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.util.HexFormat;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static com.example.server.service.ExperimentCli.JSON;
import static org.junit.jupiter.api.Assertions.*;

class ExperimentCliTest {
    private HttpServer server;
    private final AtomicInteger calls = new AtomicInteger();
    private String url;
    private final VideoContext context = new VideoContext("test", "会议", List.of(
            new VideoContext.VideoSegment(0, 100, "上午开会", null, null),
            new VideoContext.VideoSegment(100, 200, "延迟到下午", null, null)));
    private final AnalysisResult report = new AnalysisResult("会务", List.of("上午开会"),
            List.of(new AnalysisResult.Evidence(0, "ASR", "上午开会", "上午开会")), null, null);

    @BeforeEach void open() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        url = "http://127.0.0.1:" + server.getAddress().getPort();
        server.start();
    }

    @AfterEach void close() { server.stop(0); }

    private void respond(int status, String response, long delayMs) {
        server.createContext("/chat/completions", exchange -> {
            calls.incrementAndGet();
            try (exchange) {
                exchange.getRequestBody().readAllBytes();
                if (delayMs > 0) Thread.sleep(delayMs);
                if (status == 503) exchange.getResponseHeaders().add("Retry-After", "0");
                if (status == 307) exchange.getResponseHeaders().add("Location", url + "/chat/completions");
                byte[] body = response.getBytes(StandardCharsets.UTF_8);
                exchange.sendResponseHeaders(status, body.length);
                exchange.getResponseBody().write(body);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        });
    }

    private ClaimReviewService.Result review(OneShotReviewModel model) {
        return new ClaimReviewService(model).review(context, report, 0, ClaimReviewService.Strategy.FULL, List.of());
    }

    @Test void recordsOneTransportAttemptAndUsageWithoutExposingTheKey() throws Exception {
        respond(200, """
                {"choices":[{"message":{"content":"{\\"relation\\":\\"SUPPORTED\\",\\"original\\":[\\"S0.A\\"],\\"other\\":[],\\"note\\":\\"原通知\\"}"}}],
                "usage":{"prompt_tokens":72,"completion_tokens":14}}
                """, 0);
        var model = new OneShotReviewModel(url, "local", "test-key");
        var result = review(model);
        assertEquals("COMPLETED", result.status());
        assertEquals(72, result.inputTokens());
        assertEquals(14, result.outputTokens());
        assertFalse(model.prompt().contains("test-key"));
        assertThrows(IOException.class, () -> model.call("retry"));
        assertEquals(1, calls.get());
        assertEquals(1, model.requests());
    }

    @Test void invalidJsonDoesNotIssueRepair() {
        respond(200, "{\"choices\":[{\"message\":{\"content\":\"bad\"}}]}", 0);
        var result = review(new OneShotReviewModel(url, "local", "key"));
        assertEquals("INVALID_JSON", result.reason());
        assertNull(result.inputTokens());
        assertEquals(1, calls.get());
    }

    @Test void preventsAutomaticHttpRetry() {
        respond(503, "unavailable", 0);
        var model = new OneShotReviewModel(url, "local", "key");
        assertEquals("INCOMPLETE", review(model).status());
        assertEquals(1, model.requests());
        assertEquals(1, calls.get());
    }

    @Test void blocksRedirects() {
        respond(307, "redirect", 0);
        assertEquals("INCOMPLETE", review(new OneShotReviewModel(url, "local", "key")).status());
        assertEquals(1, calls.get());
    }

    @Test void deadlineIsNotAbstention() {
        respond(200, "{}", 700);
        var model = new OneShotReviewModel(url, "local", "key", 250);
        var result = review(model);
        assertEquals("TIMEOUT", result.reason());
        assertNull(result.relation());
        assertEquals(1, calls.get());
    }

    @Test void dryRunAndFollowupNeverRepeatBaseGroups(@TempDir Path tmp) throws Exception {
        var input = tmp.resolve("input.json");
        var output = tmp.resolve("output.json");
        var c = new ExperimentCli.Case("a", context, report, 0, List.of(), false);
        JSON.writeValue(input.toFile(), List.of(c));
        String[] args = {"review", input.toString(), output.toString()};
        ExperimentCli.main(args);
        var rows = JSON.readTree(Files.readAllBytes(output));
        String originalDigest = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                .digest(Files.readAllBytes(input)));
        assertEquals(2, rows.size());
        for (var row : rows) {
            assertEquals(0, row.get("requests").asInt());
            assertEquals(originalDigest, row.get("inputSha256").asText());
            assertEquals("DRY_RUN", row.at("/result/status").asText());
        }
        assertThrows(IllegalArgumentException.class, () -> ExperimentCli.main(args));
        JSON.writeValue(input.toFile(), List.of(new ExperimentCli.Case("a", context, report, 0,
                List.of("S1.A"), true)));
        var followup = ExperimentCli.review(input, false, output);
        String updatedDigest = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                .digest(Files.readAllBytes(input)));
        assertNotEquals(originalDigest, updatedDigest);
        assertEquals(3, followup.size());
        assertEquals(ClaimReviewService.Strategy.E3, followup.getLast().strategy());
        assertEquals(rows.get(0).get("elapsedMs").asLong(), followup.getFirst().elapsedMs());
        for (var row : followup) {
            assertEquals(updatedDigest, row.inputSha256());
            assertEquals(rows.get(0).get("baseInputFingerprint").asText(), row.baseInputFingerprint());
        }
        var modified = JSON.readTree(Files.readAllBytes(input));
        // Removing an empty field does not change the typed VideoContext fingerprint.
        ((ObjectNode) modified.at("/0/context/segments/0")).remove("ocrTexts");
        JSON.writeValue(input.toFile(), modified);
        assertThrows(IllegalArgumentException.class, () -> ExperimentCli.review(input, false, output));
        var unbound = JSON.readTree(Files.readAllBytes(output));
        ((ObjectNode) unbound.get(0)).remove("inputSha256");
        var oldOutput = tmp.resolve("old-output.json");
        JSON.writeValue(oldOutput.toFile(), unbound);
        JSON.writeValue(input.toFile(), List.of(c));
        assertThrows(IllegalArgumentException.class, () -> ExperimentCli.review(input, false, oldOutput));
        JSON.writeValue(input.toFile(), List.of(new ExperimentCli.Case("a",
                new VideoContext("test", "不同问题", context.segments()), report, 0, List.of("S1.A"), true)));
        assertThrows(IllegalArgumentException.class, () -> ExperimentCli.review(input, false, output));
        JSON.writeValue(input.toFile(), List.of(c, c));
        assertThrows(IllegalArgumentException.class, () -> ExperimentCli.review(input, false, null));
    }

    @Test void cliDoesNotEchoMalformedInput(@TempDir Path tmp) throws Exception {
        var input = tmp.resolve("input.json");
        Files.writeString(input, "[[PRIVATE_PAYLOAD]]");
        var error = assertThrows(IllegalArgumentException.class, () -> ExperimentCli.main(new String[]{
                "review", input.toString(), tmp.resolve("output.json").toString()
        }));
        assertEquals("Experiment failed at review (JsonParseException)", error.getMessage());
        assertNull(error.getCause());
    }

    @Test void initialLiveReviewCannotRequestManualEvidence(@TempDir Path tmp) throws Exception {
        var input = tmp.resolve("input.json");
        JSON.writeValue(input.toFile(), List.of(new ExperimentCli.Case("a", context, report, 0,
                List.of("S1.A"), true)));

        var error = assertThrows(IllegalArgumentException.class, () -> ExperimentCli.review(input, true, null));
        assertEquals("Live E3 requires the previous base review", error.getMessage());
    }
}
