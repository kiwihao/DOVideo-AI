package com.example.server.service;

import com.example.server.dto.VideoContext;
import com.example.server.dto.VideoContext.VideoSegment;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.stream.IntStream;

/** IDs are scoped to one immutable, full VideoContext. Never re-number a retrieved subset. */
public final class EvidenceSelection {
    private static final List<String> CUES = List.of(
            "改为", "改到", "调整", "更正", "延长", "取消", "延期", "更新", "以此为准");

    private EvidenceSelection() {}

    /** Retrieval priority only. Evidence must be re-ordered chronologically before prompting. */
    public static List<VideoSegment> extras(VideoContext full, VideoContext seen, boolean preferCues) {
        var read = new HashSet<>(seen.segments());
        return full.segments().stream()
                .filter(segment -> !read.contains(segment))
                .filter(segment -> !segment.transcript().isBlank()
                        || segment.ocrTexts().stream().anyMatch(text -> !text.isBlank()))
                .distinct()
                .sorted(Comparator.comparing((VideoSegment s) -> preferCues && hasCue(s)).reversed()
                        .thenComparing(Comparator.comparingLong(VideoSegment::startMs).reversed()))
                .limit(2).toList();
    }

    private static boolean hasCue(VideoSegment segment) {
        return CUES.stream().anyMatch(cue -> segment.transcript().contains(cue)
                || segment.ocrTexts().stream().anyMatch(text -> text.contains(cue)));
    }

    public static List<String> ids(VideoContext full, VideoContext selected) {
        var seen = new HashSet<>(selected.segments());
        return timeline(full).stream().filter(row -> seen.contains(row.segment()))
                .flatMap(row -> row.entries().stream()).map(Citation::id).toList();
    }

    public record Citation(String id, String source, long startMs, long endMs, String text) {}

    record Row(VideoSegment segment, List<Citation> entries) {}

    static List<Row> timeline(VideoContext full) {
        return IntStream.range(0, full.segments().size())
                .mapToObj(i -> row(i, full.segments().get(i)))
                .sorted(Comparator.comparingLong(row -> row.segment().startMs()))
                .toList();
    }

    private static Row row(int index, VideoSegment segment) {
        List<Citation> entries = new ArrayList<>();
        String prefix = "S" + index;
        if (!segment.transcript().isBlank()) {
            entries.add(new Citation(prefix + ".A", "ASR", segment.startMs(), segment.endMs(), segment.transcript()));
        }
        for (int i = 0; i < segment.ocrTexts().size(); i++) {
            String text = segment.ocrTexts().get(i);
            if (!text.isBlank()) {
                entries.add(new Citation(prefix + ".O" + i, "OCR", segment.startMs(), segment.endMs(), text));
            }
        }
        return new Row(segment, List.copyOf(entries));
    }
}
