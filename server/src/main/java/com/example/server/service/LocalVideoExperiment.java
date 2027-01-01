package com.example.server.service;

import com.example.server.config.ThreadPoolConfig;
import com.example.server.dto.AnalysisMode;
import com.example.server.dto.AgentState;
import com.example.server.dto.TaskStatus;
import com.example.server.dto.VideoContext;
import com.example.server.service.mode.ModeRegistry;
import com.example.server.utils.AliyunAsrUtils;
import com.example.server.utils.DeepSeekUtils;
import com.example.server.utils.EmbeddingUtils;
import com.example.server.utils.MinioUtils;
import com.example.server.utils.OcrUtils;
import dev.langchain4j.data.message.SystemMessage;
import dev.langchain4j.data.message.UserMessage;
import dev.langchain4j.model.chat.ChatModel;
import dev.langchain4j.model.chat.request.ChatRequest;
import dev.langchain4j.model.chat.request.ResponseFormat;
import dev.langchain4j.model.chat.response.ChatResponse;
import io.minio.MinioClient;

import java.io.File;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static com.example.server.service.ExperimentCli.*;

/** Opt-in local experiment only. No application DB, MQ, production secrets or shared checkpoints. */
final class LocalVideoExperiment {
    private static final String REPORT_PROMPT_VERSION = "p0-report-v2";
    private static final int REPORT_MAX_TOKENS = 768;
    private static final double REPORT_TEMPERATURE = 0;

    record Media(String video, String file, String question) {}
    record Capture(VideoContext context, String asrModel, Map<String, Object> trace, String uploadedVideo) {}

    static void ingest(Path input, Path output) throws Exception {
        Media media = JSON.readValue(input.toFile(), Media.class);
        if (!media.video().matches("[a-zA-Z0-9_-]{1,64}") || media.question().isBlank()) {
            throw new IllegalArgumentException("Anonymous video ID and question required");
        }
        String endpoint = localUrl("P0_MINIO_ENDPOINT");
        var client = MinioClient.builder().endpoint(endpoint).region("us-east-1")
                .credentials(require("P0_MINIO_ACCESS_KEY"), require("P0_MINIO_SECRET_KEY")).build();
        var storage = new MinioUtils(client, require("P0_MINIO_BUCKET"), endpoint);
        String asrModel = require("P0_ASR_MODEL");
        var asr = new AliyunAsrUtils(System.getenv().getOrDefault("P0_ASR_KEY", "local"),
                localUrl("P0_ASR_URL"), asrModel);
        var metrics = new AgentTelemetry(null, JSON);
        String traceId = metrics.start(-1L, media.question());
        var pools = new ThreadPoolConfig();
        var audio = pools.asrExecutor();
        var visual = pools.ocrExecutor();
        var builder = new VideoContextService(new SegmentedTranscriptionService(asr, metrics),
                new OcrUtils("tesseract"), storage, audio, visual, metrics);
        String uploaded = null;
        VideoContext context = null;
        try {
            uploaded = storage.uploadLocalFile(new File(media.file()));
            context = builder.build(uploaded, media.question(), traceId);
            // Keep the local frame references for manual checks. Only text and times go into the report.
            writeResult(output, new Capture(new VideoContext(media.video(), media.question(), context.segments()),
                    asrModel, metrics.latest(-1L, media.question()), uploaded));
        } catch (Exception failure) {
            try {
                if (context != null) builder.deleteEvidenceFrames(context);
            } finally {
                if (uploaded != null) {
                    try {
                        storage.removeFile(uploaded);
                    } catch (RuntimeException cleanupFailure) {
                        failure.addSuppressed(cleanupFailure);
                    }
                }
            }
            throw failure;
        } finally {
            audio.shutdown();
            visual.shutdown();
            metrics.clear();
        }
    }

    record Attempt(String stage, String system, String prompt, String output, String providerModel,
                   Integer inputTokens, Integer outputTokens) {}
    record Generation(String status, String error, String model, String promptVersion, boolean constrainedDecoding,
                      Map<String, Object> requestSettings, AnalysisMode mode,
                      String retrieval, VideoContext context, AgentState state, String markdown,
                      Map<String, Object> metrics, List<Attempt> attempts, long elapsedMs,
                      Map<String, Object> trace) {}

    static Generation report(Path input) throws Exception {
        var job = JSON.readTree(input.toFile());
        AnalysisMode mode = AnalysisMode.valueOf(job.path("mode").asText("GENERAL"));
        VideoContext raw = JSON.treeToValue(job.required("context"), VideoContext.class);
        VideoContext context = new VideoContext(raw.source(), raw.userGoal(), raw.segments().stream()
                .map(s -> new VideoContext.VideoSegment(s.startMs(), s.endMs(), s.transcript(),
                        s.ocrTexts(), List.of())).toList());
        String url = localUrl("P0_BASE_URL");
        String model = require("P0_MODEL");
        boolean constrained = Boolean.parseBoolean(System.getenv("P0_REPORT_CONSTRAINED"));
        var attempts = new ArrayList<Attempt>();
        var telemetry = new AgentTelemetry(null, JSON);
        telemetry.start(-1L, context.userGoal(), mode);
        var pool = new ThreadPoolConfig().modelCallExecutor();
        long start = System.nanoTime();
        AgentState state = null;
        String error = null;
        try {
            var chat = new DeepSeekUtils(key(), url, model, 60, 0, 0, 0, telemetry, JSON, pool) {
                @Override
                protected ChatResponse providerChat(ChatModel provider, SystemMessage system, UserMessage user) {
                    if (!constrained) return super.providerChat(provider, system, user);
                    return provider.chat(ChatRequest.builder().messages(system, user)
                            .temperature(REPORT_TEMPERATURE).maxOutputTokens(REPORT_MAX_TOKENS)
                            .responseFormat(ResponseFormat.JSON).build());
                }

                @Override
                protected void observeAttempt(String stage, String system, String prompt, ChatResponse reply) {
                    var usage = reply == null ? null : reply.tokenUsage();
                    attempts.add(new Attempt(stage, system, prompt, reply == null ? null : reply.aiMessage().text(),
                            reply == null ? null : reply.modelName(), usage == null ? null : usage.inputTokenCount(),
                            usage == null ? null : usage.outputTokenCount()));
                }
            };
            // The evaluation has no embedding endpoint. Use the existing lexical fallback explicitly.
            var embeddings = new EmbeddingUtils("unused", url, "disabled") {
                @Override public List<Double> embed(String text) { return List.of(); }
            };
            var selector = new LongVideoContextService(telemetry, null,
                    new VideoChunkingService(chat, embeddings, telemetry),
                    new VideoEvidenceRetrievalService(chat, embeddings, null, telemetry));
            var loop = new AgentLoopService(chat, selector, null, telemetry, new EvidenceVerificationService(),
                    null, 2, 120_000, 50_000, 0);
            state = loop.run(null, context, new ModeRegistry().of(mode));
        } catch (RuntimeException e) {
            error = e.getClass().getSimpleName();
        } finally {
            telemetry.clear();
            pool.shutdown();
        }
        var scores = new AgentEvaluationService(null, new EvidenceVerificationService()).evaluate(context, state);
        Map<String, Object> requestSettings = constrained
                ? Map.of("temperature", REPORT_TEMPERATURE, "max_tokens", REPORT_MAX_TOKENS,
                        "response_format", Map.of("type", "json_object"))
                : Map.of();
        return new Generation(state == null ? "GENERATION_FAILED" : "COMPLETED", error, model,
                REPORT_PROMPT_VERSION, constrained, requestSettings, mode, "LEXICAL_NO_EMBEDDING", context, state,
                state == null ? null : TaskStatus.completed(state).result(), scores, attempts,
                TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start),
                telemetry.latest(-1L, context.userGoal(), mode));
    }
}
