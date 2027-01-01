package com.example.server.service;

import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

/**
 * Carries the deadline and cumulative usage gate on the orchestration thread for one attempt.
 * A single request may increase estimated usage past the gate; subsequent calls stop.
 */
public final class AgentExecutionBudget {

    private static final ThreadLocal<Limits> CURRENT = new ThreadLocal<>();

    private record Limits(long deadlineNanos, Consumer<String> checkUsage) { }

    private AgentExecutionBudget() {
    }

    public static Scope open(long maxDurationMs) {
        return open(maxDurationMs, null);
    }

    static Scope open(long maxDurationMs, Consumer<String> checkUsage) {
        if (maxDurationMs < 1) throw new IllegalArgumentException("Agent 执行时长预算必须大于 0");
        Limits previous = CURRENT.get();
        long requested = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(maxDurationMs);
        long deadline = previous == null ? requested : Math.min(previous.deadlineNanos(), requested);
        if (previous != null && checkUsage == null) checkUsage = previous.checkUsage();
        CURRENT.set(new Limits(deadline, checkUsage));
        return () -> {
            if (previous == null) {
                CURRENT.remove();
            } else {
                CURRENT.set(previous);
            }
        };
    }

    public static long remainingMillis() {
        Limits limits = CURRENT.get();
        if (limits == null) return Long.MAX_VALUE;
        long remainingNanos = limits.deadlineNanos() - System.nanoTime();
        if (remainingNanos <= 0) throw new DeadlineExceededException("Agent 已耗尽执行时长预算");
        return Math.max(1, TimeUnit.NANOSECONDS.toMillis(remainingNanos));
    }

    public static void check(String stage) {
        try {
            remainingMillis();
        } catch (DeadlineExceededException e) {
            throw new DeadlineExceededException(stage + " 已停止：" + e.getMessage());
        }
        Limits limits = CURRENT.get();
        if (limits != null && limits.checkUsage() != null) limits.checkUsage().accept(stage);
    }

    static RuntimeException exhaustion(Throwable error) {
        Throwable current = error;
        for (int depth = 0; current != null && depth < 16; depth++) {
            if (current instanceof DeadlineExceededException deadline) return deadline;
            if (current instanceof AgentLoopService.BudgetExceededException usage) return usage;
            if (current.getCause() == current) break;
            current = current.getCause();
        }
        return null;
    }

    public static void rethrowIfExhausted(Throwable error) {
        RuntimeException exhausted = exhaustion(error);
        if (exhausted != null) throw exhausted;
    }

    @FunctionalInterface
    public interface Scope extends AutoCloseable {
        @Override
        void close();
    }

    public static class DeadlineExceededException extends IllegalStateException {
        public DeadlineExceededException(String message) {
            super(message);
        }
    }
}
