package com.example.server.config;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Configuration;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * 启用任务有界恢复扫描与 SSE 心跳对账定时任务；单测或离线模式可通过
 * {@code analysis.scheduling.enabled=false} 关闭，避免后台线程干扰。
 */
@Configuration
@EnableScheduling
@ConditionalOnProperty(name = "analysis.scheduling.enabled", havingValue = "true", matchIfMissing = true)
public class AnalysisSchedulingConfig {
}
