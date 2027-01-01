package com.example.server.service;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import dev.langchain4j.data.message.AiMessage;
import dev.langchain4j.data.message.ChatMessage;
import dev.langchain4j.data.message.SystemMessage;
import dev.langchain4j.data.message.UserMessage;
import dev.langchain4j.exception.HttpException;
import dev.langchain4j.exception.NonRetriableException;
import dev.langchain4j.exception.RetriableException;
import dev.langchain4j.model.chat.ChatModel;
import dev.langchain4j.model.chat.request.ChatRequest;
import dev.langchain4j.model.chat.response.ChatResponse;
import dev.langchain4j.model.output.TokenUsage;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * 仅供本地离线消融与校准（--live）使用的回环 OpenAI 兼容客户端：
 * 强制校验 http://127.0.0.1，禁用任何 HTTP 重定向（Redirect.NEVER），关闭自动重试，
 * 固定解码参数并如实提取 provider 真实 Token 用量（缺失时保持 null，不做伪造）。
 */
final class LoopbackChatModel implements ChatModel {

    private final URI endpoint;
    private final String modelName;
    private final String apiKey;
    private final Duration timeout;
    private final Double temperature;
    private final Integer maxOutputTokens;
    private final boolean jsonObjectFormat;
    private final ObjectMapper mapper;
    private final HttpClient http;

    LoopbackChatModel(String baseUrl,
                      String modelName,
                      String apiKey,
                      long timeoutMs,
                      Double temperature,
                      Integer maxOutputTokens,
                      boolean jsonObjectFormat,
                      ObjectMapper mapper) {
        String normalized = validateLoopbackUrl("endpoint", baseUrl);
        this.endpoint = URI.create(normalized + "/chat/completions");
        if (modelName == null || modelName.isBlank()) {
            throw new IllegalArgumentException("Missing model name");
        }
        this.modelName = modelName;
        this.apiKey = apiKey == null || apiKey.isBlank() ? "local" : apiKey;
        this.timeout = Duration.ofMillis(Math.max(100L, timeoutMs));
        this.temperature = temperature;
        this.maxOutputTokens = maxOutputTokens;
        this.jsonObjectFormat = jsonObjectFormat;
        this.mapper = mapper;
        this.http = HttpClient.newBuilder()
                .version(HttpClient.Version.HTTP_1_1)
                .connectTimeout(this.timeout)
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
    }

    static String validateLoopbackUrl(String name, String raw) {
        if (raw == null || raw.isBlank()) {
            throw new IllegalArgumentException("Missing " + name);
        }
        String value = raw.trim().replaceAll("/+$", "");
        URI uri = URI.create(value);
        if (!"http".equals(uri.getScheme())
                || !"127.0.0.1".equals(uri.getHost())
                || uri.getUserInfo() != null
                || uri.getQuery() != null
                || uri.getFragment() != null) {
            throw new IllegalArgumentException(name + " must be an HTTP 127.0.0.1 loopback endpoint");
        }
        return value;
    }

    @Override
    public ChatResponse doChat(ChatRequest request) {
        List<Map<String, String>> messages = new ArrayList<>();
        for (ChatMessage msg : request.messages()) {
            if (msg instanceof SystemMessage sm) {
                messages.add(Map.of("role", "system", "content", sm.text()));
            } else if (msg instanceof UserMessage um) {
                messages.add(Map.of("role", "user", "content", um.singleText()));
            } else if (msg instanceof AiMessage am) {
                messages.add(Map.of("role", "assistant", "content", am.text()));
            }
        }
        Map<String, Object> body = new LinkedHashMap<>();
        body.put("model", modelName);
        body.put("messages", messages);
        Double effTemp = request.parameters() != null && request.parameters().temperature() != null
                ? request.parameters().temperature() : temperature;
        Integer effMaxTokens = request.parameters() != null && request.parameters().maxOutputTokens() != null
                ? request.parameters().maxOutputTokens() : maxOutputTokens;
        if (effTemp != null) body.put("temperature", effTemp);
        if (effMaxTokens != null) body.put("max_tokens", effMaxTokens);
        if (jsonObjectFormat) {
            body.put("response_format", Map.of("type", "json_object"));
        }

        try {
            byte[] payload = mapper.writeValueAsBytes(body);
            HttpRequest httpReq = HttpRequest.newBuilder(endpoint)
                    .timeout(timeout)
                    .header("Content-Type", "application/json")
                    .header("Authorization", "Bearer " + apiKey)
                    .POST(HttpRequest.BodyPublishers.ofByteArray(payload))
                    .build();
            HttpResponse<String> response = http.send(httpReq, HttpResponse.BodyHandlers.ofString());
            int status = response.statusCode();
            if (status >= 300 && status < 400) {
                throw new NonRetriableException("HTTP redirect blocked: status=" + status);
            }
            if (status < 200 || status >= 300) {
                if (status == 408 || status == 429 || status >= 500) {
                    throw new HttpException(status, "HTTP " + status);
                }
                throw new NonRetriableException("HTTP " + status);
            }
            JsonNode root = mapper.readTree(response.body());
            String content = root.at("/choices/0/message/content").asText("");
            String respModel = root.path("model").asText(modelName);
            TokenUsage usage = parseUsage(root.path("usage"));
            ChatResponse.Builder builder = ChatResponse.builder()
                    .aiMessage(AiMessage.from(content))
                    .modelName(respModel);
            if (usage != null) builder.tokenUsage(usage);
            return builder.build();
        } catch (NonRetriableException | HttpException e) {
            throw e;
        } catch (HttpTimeoutException e) {
            throw new RetriableException("Loopback model timeout", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Loopback model interrupted", e);
        } catch (IOException e) {
            throw new RetriableException("Loopback model IO error", e);
        }
    }

    private TokenUsage parseUsage(JsonNode usage) {
        if (usage == null || usage.isMissingNode() || usage.isNull()) return null;
        JsonNode inNode = usage.path("prompt_tokens");
        JsonNode outNode = usage.path("completion_tokens");
        JsonNode totalNode = usage.path("total_tokens");
        Integer inTokens = inNode.isIntegralNumber() ? Integer.valueOf(inNode.asInt()) : null;
        Integer outTokens = outNode.isIntegralNumber() ? Integer.valueOf(outNode.asInt()) : null;
        Integer totalTokens;
        if (totalNode.isIntegralNumber()) {
            totalTokens = Integer.valueOf(totalNode.asInt());
        } else if (inTokens != null && outTokens != null) {
            totalTokens = Integer.valueOf(inTokens + outTokens);
        } else {
            totalTokens = null;
        }
        // 保留任意非空字段（包括仅 total_tokens 或部分缺失），绝不丢弃 total-only 或把未知项补成 0。
        if (inTokens == null && outTokens == null && totalTokens == null) return null;
        return new TokenUsage(inTokens, outTokens, totalTokens);
    }
}
