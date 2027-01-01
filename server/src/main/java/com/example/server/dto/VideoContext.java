package com.example.server.dto;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;

/**
 * 将视频中的语音和画面信息按时间轴整理成 Agent 可消费的统一上下文。
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record VideoContext(
        String source,
        String userGoal,
        List<VideoSegment> segments
) {
    private static final ObjectMapper FINGERPRINT_MAPPER = new ObjectMapper();

    public VideoContext {
        if (source == null || source.isBlank()) throw new IllegalArgumentException("video source is required");
        userGoal = userGoal == null ? "" : userGoal.trim();
        segments = segments == null ? List.of() : List.copyOf(segments);
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record VideoSegment(
            long startMs,
            long endMs,
            String transcript,
            List<String> ocrTexts,
            List<String> evidenceFrames
    ) {
        public VideoSegment {
            if (startMs < 0 || endMs <= startMs) throw new IllegalArgumentException("invalid segment range");
            transcript = transcript == null ? "" : transcript.trim();
            ocrTexts = ocrTexts == null ? List.of() : List.copyOf(ocrTexts);
            evidenceFrames = evidenceFrames == null ? List.of() : List.copyOf(evidenceFrames);
        }
    }

    public String transcriptText() {
        return segments.stream()
                .map(VideoSegment::transcript)
                .filter(text -> !text.isBlank())
                .collect(java.util.stream.Collectors.joining("\n"));
    }

    /**
     * 计算权威视频上下文快照指纹：
     * {@code ctx1:} + 小写 SHA-256（紧凑 UTF-8 JSON 数组
     * {@code [source, [[startMs, endMs, transcript, ocrTexts, evidenceFrames], ...]]}，严格按 DTO 原序，不排序不做额外归一）。
     * 目标与模式由任务键 K=(mediaId, goalDigest(goal, mode)) 单独绑定，不混入上下文指纹。
     */
    public String fingerprint() {
        return fingerprint(this);
    }

    public static String fingerprint(VideoContext context) {
        if (context == null) throw new IllegalArgumentException("video context is required");
        List<Object> segmentRows = new ArrayList<>(context.segments().size());
        for (VideoSegment seg : context.segments()) {
            List<Object> row = new ArrayList<>(5);
            row.add(seg.startMs());
            row.add(seg.endMs());
            row.add(seg.transcript());
            row.add(seg.ocrTexts());
            row.add(seg.evidenceFrames());
            segmentRows.add(row);
        }
        List<Object> payload = List.of(context.source(), segmentRows);
        try {
            byte[] bytes = FINGERPRINT_MAPPER.writeValueAsString(payload).getBytes(StandardCharsets.UTF_8);
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return "ctx1:" + HexFormat.of().formatHex(digest.digest(bytes));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 is not available", e);
        } catch (Exception e) {
            throw new IllegalStateException("无法计算 VideoContext 指纹", e);
        }
    }
}
