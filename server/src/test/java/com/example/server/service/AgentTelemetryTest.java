package com.example.server.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AgentTelemetryTest {
    @Test
    void cachePressurePreservesRunningAttemptUsageAndDropsItOnlyAfterClear() throws Exception {
        var telemetry = new AgentTelemetry(null, new ObjectMapper());
        String traceId = telemetry.start(1L, "运行中的分析");
        telemetry.bind(traceId); // AiService binds the ID returned by start again on the same thread.
        telemetry.modelCall("EXECUTOR", "data", "result", 1, 2, System.nanoTime());
        var originalUsage = telemetry.currentUsage();

        try (var worker = Executors.newSingleThreadExecutor()) {
            worker.submit(() -> {
                for (long taskId = 2; taskId <= 505; taskId++) {
                    telemetry.start(taskId, "其他分析");
                    telemetry.clear();
                }
            }).get(10, TimeUnit.SECONDS);

            assertEquals(traceId, telemetry.latest(1L, "运行中的分析").get("traceId"));
            assertEquals(originalUsage, telemetry.currentUsage());
            telemetry.modelAttemptFailed("retry prompt", 1);
            assertEquals(2, telemetry.currentModelUsage().calls());
            assertTrue(telemetry.currentUsage().estimatedTokens() > originalUsage.estimatedTokens());
            assertTrue(telemetry.currentUsage().estimatedCost() > originalUsage.estimatedCost());

            telemetry.clear();
            worker.submit(() -> {
                telemetry.start(506L, "后来开始的分析");
                telemetry.clear();
            }).get(10, TimeUnit.SECONDS);
            assertTrue(telemetry.latest(1L, "运行中的分析").isEmpty());
        } finally {
            telemetry.clear();
        }
    }
}
