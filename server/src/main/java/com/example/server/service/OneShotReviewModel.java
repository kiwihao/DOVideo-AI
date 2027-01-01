package com.example.server.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import okhttp3.MediaType;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.RequestBody;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * One instance per claim and strategy. The network interceptor also guards against
 * follow-ups such as a 503 with Retry-After: 0. No structured-output repair call.
 */
final class OneShotReviewModel implements ClaimReviewService.Model {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final OkHttpClient HTTP = new OkHttpClient.Builder()
            .callTimeout(15, TimeUnit.SECONDS)
            .readTimeout(15, TimeUnit.SECONDS)
            .retryOnConnectionFailure(false)
            .followRedirects(false)
            .followSslRedirects(false)
            .addNetworkInterceptor(chain -> {
                var sent = chain.request().tag(AtomicBoolean.class);
                if (sent == null || !sent.compareAndSet(false, true)) throw new IOException("REQUEST_LIMIT");
                return chain.proceed(chain.request());
            }).build();

    private final String baseUrl;
    private final String model;
    private final String key;
    private final AtomicBoolean started = new AtomicBoolean();
    private final AtomicBoolean sent = new AtomicBoolean();
    private final OkHttpClient http;
    private String prompt;
    private String raw;
    private Integer httpStatus;

    OneShotReviewModel(String baseUrl, String model, String key) {
        this(baseUrl, model, key, 15_000);
    }

    OneShotReviewModel(String baseUrl, String model, String key, int timeoutMs) {
        if (timeoutMs <= 0 || timeoutMs > 15_000) throw new IllegalArgumentException("timeout");
        this.baseUrl = baseUrl;
        this.model = model;
        this.key = key;
        this.http = HTTP.newBuilder().callTimeout(timeoutMs, TimeUnit.MILLISECONDS).build();
    }

    @Override
    public ClaimReviewService.Reply call(String prompt) throws IOException {
        if (!started.compareAndSet(false, true)) throw new IOException("REQUEST_LIMIT");
        this.prompt = prompt;
        var payload = Map.of("model", model, "temperature", 0, "max_tokens", 384,
                "messages", List.of(Map.of("role", "user", "content", prompt)),
                "response_format", Map.of("type", "json_object"));
        var request = new Request.Builder().url(baseUrl + "/chat/completions")
                .header("Authorization", "Bearer " + key)
                .tag(AtomicBoolean.class, sent)
                .post(RequestBody.create(JSON.writeValueAsBytes(payload), MediaType.get("application/json")))
                .build();
        try (var response = http.newCall(request).execute()) {
            httpStatus = response.code();
            if (!response.isSuccessful() || response.body() == null) throw new IOException("HTTP_" + httpStatus);
            var body = JSON.readTree(response.body().byteStream());
            var content = body.path("choices").path(0).path("message").path("content");
            raw = content.textValue();
            var usage = body.path("usage");
            return new ClaimReviewService.Reply(raw, tokens(usage.path("prompt_tokens")),
                    tokens(usage.path("completion_tokens")));
        }
    }

    private Integer tokens(JsonNode n) {
        return n.isIntegralNumber() && n.canConvertToInt() && n.intValue() >= 0 ? n.intValue() : null;
    }

    int requests() { return sent.get() ? 1 : 0; }
    String prompt() { return prompt; }
    String raw() { return raw; }
    Integer httpStatus() { return httpStatus; }
}
