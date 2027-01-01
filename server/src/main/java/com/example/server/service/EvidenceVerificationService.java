package com.example.server.service;

import com.example.server.dto.AnalysisResult;
import com.example.server.dto.VideoContext;
import org.springframework.stereotype.Service;

import java.text.Normalizer;
import java.util.List;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Stream;

@Service
public class EvidenceVerificationService {

    public boolean timestampCovered(VideoContext context, AnalysisResult.Evidence evidence) {
        return context != null && evidence != null && context.segments().stream()
                .anyMatch(segment -> containsTimestamp(segment, evidence.timestampMs()));
    }

    public boolean supported(VideoContext context, AnalysisResult.Evidence evidence) {
        if (context == null || evidence == null || evidence.content().isBlank()) return false;
        String source = evidence.source().toUpperCase(Locale.ROOT);
        if (!List.of("ASR", "OCR", "ASR+OCR").contains(source)) return false;

        return context.segments().stream()
                .filter(segment -> containsTimestamp(segment, evidence.timestampMs()))
                .flatMap(segment -> sourceTexts(segment, source))
                .anyMatch(candidate -> textMatches(evidence.content(), candidate));
    }

    public boolean supportsClaim(VideoContext context,
                                 String claim,
                                 AnalysisResult.Evidence evidence) {
        return evidence != null
                && !normalize(claim).isEmpty()
                && normalize(claim).equals(normalize(evidence.claim()))
                && supported(context, evidence);
    }

    private boolean containsTimestamp(VideoContext.VideoSegment segment, long timestampMs) {
        return timestampMs >= segment.startMs() && timestampMs < segment.endMs();
    }

    private Stream<String> sourceTexts(VideoContext.VideoSegment segment, String source) {
        var speech = Stream.of(segment.transcript());
        var frames = segment.ocrTexts().stream();
        return switch (source) {
            case "ASR" -> speech;
            case "OCR" -> frames;
            default -> Stream.concat(speech, frames);
        };
    }

    // Punctuation can be ignored in prose, but between numbers it may be a date, time or ratio separator.
    private static final String NUMERIC_SEPARATORS = "[\\p{P}\\p{S}\\p{Z}\\s]+";
    private static final Pattern SEPARATORS = Pattern.compile(
            "(?<=\\p{N})(" + NUMERIC_SEPARATORS + ")(?=\\p{N})"
                    + "|(?<!\\p{N})\\.|\\.(?!\\p{N})|[\\p{P}\\p{S}\\p{Z}\\s&&[^.\\-+%]]+");
    private static final Pattern SPACES = Pattern.compile("[\\p{Z}\\s]+");
    private static final Pattern NUMERIC_PREFIX = Pattern.compile("\\p{N}" + NUMERIC_SEPARATORS + "$");
    private static final Pattern NUMERIC_SUFFIX = Pattern.compile("^" + NUMERIC_SEPARATORS + "\\p{N}");

    static boolean textMatches(String evidence, String candidate) {
        String quote = normalize(evidence);
        String text = normalize(candidate);
        if (quote.isEmpty()) return false;
        for (int i = text.indexOf(quote); i >= 0; i = text.indexOf(quote, i + 1)) {
            int end = i + quote.length();
            if (i > 0 && Character.isDigit(quote.charAt(0))
                    && (Character.isDigit(text.charAt(i - 1)) || ".+-".indexOf(text.charAt(i - 1)) >= 0
                    || NUMERIC_PREFIX.matcher(text).region(0, i).find())) continue;
            if (end < text.length() && Character.isDigit(quote.charAt(quote.length() - 1))
                    && (Character.isDigit(text.charAt(end)) || ".%".indexOf(text.charAt(end)) >= 0
                    || NUMERIC_SUFFIX.matcher(text).region(end, text.length()).lookingAt())) continue;
            return true;
        }
        return false;
    }

    static String normalize(String value) {
        if (value == null) return "";
        String text = Normalizer.normalize(value, Normalizer.Form.NFKC)
                .replace('−', '-').toLowerCase(Locale.ROOT);
        return SEPARATORS.matcher(text).replaceAll(match -> {
            if (match.group(1) == null) return "";
            String separator = SPACES.matcher(match.group(1)).replaceAll("");
            return Matcher.quoteReplacement(separator.isEmpty() ? " " : separator);
        });
    }
}
