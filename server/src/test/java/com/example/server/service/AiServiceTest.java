package com.example.server.service;

import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.example.server.dto.AgentState;
import com.example.server.dto.AnalysisMode;
import com.example.server.dto.AnalysisResult;
import com.example.server.dto.VideoContext;
import com.example.server.entity.MediaFile;
import com.example.server.mapper.MediaFileMapper;
import com.example.server.service.mode.ModeProfile;
import com.example.server.service.mode.ModeRegistry;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.slf4j.LoggerFactory;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class AiServiceTest {
    @Test
    void followUpIncludesPreviousReportOnlyIfItsQualityCheckPassed() {
        var checkpoints = mock(AgentCheckpointService.class);
        var loop = mock(AgentLoopService.class);
        var telemetry = new AgentTelemetry(null, new ObjectMapper());
        var service = new AiService(null, null, null, loop, checkpoints, telemetry, null, null, null, null,
                new ModeRegistry());
        long mediaId = 7L;
        String previousGoal = "核验地点";
        String question = "最终在哪里？";
        var context = new VideoContext("local", previousGoal,
                List.of(new VideoContext.VideoSegment(0, 1000, "地点临时调整", List.of(), List.of())));
        var report = new AnalysisResult("地点报告", List.of("活动在一号厅"), List.of(), List.of(), List.of());
        var unverified = new AgentState(previousGoal, null, report, null, 1);
        var criticised = new AgentState(previousGoal, null, report,
                new AgentState.CriticResult(false, List.of(), List.of(), report.conclusions(), List.of()), 1);
        var verified = new AgentState(previousGoal, null, report,
                new AgentState.CriticResult(true, List.of(), List.of(), List.of(), List.of()), 1);
        when(checkpoints.loadContext(mediaId)).thenReturn(context);
        when(checkpoints.loadResult(mediaId, previousGoal, AnalysisMode.GENERAL))
                .thenReturn(unverified, criticised, verified);
        when(loop.runStateless(eq(mediaId), any(VideoContext.class), any(ModeProfile.class))).thenReturn(verified);

        for (int i = 0; i < 3; i++) service.followUp(mediaId, previousGoal, question);

        var sent = ArgumentCaptor.forClass(VideoContext.class);
        verify(loop, times(3)).runStateless(eq(mediaId), sent.capture(), any(ModeProfile.class));
        verify(loop, never()).run(anyLong(), any(VideoContext.class), any(ModeProfile.class));
        var followUps = sent.getAllValues();
        assertEquals(question, followUps.get(0).userGoal());
        assertEquals(question, followUps.get(1).userGoal());
        assertTrue(followUps.get(2).userGoal().contains(report.conclusions().getFirst()));
        assertTrue(followUps.get(2).userGoal().contains(question));
        followUps.forEach(followUp -> assertEquals(context.segments(), followUp.segments()));
    }

    @Test
    void failedAnalysisLogsTheStageAndTypeWithoutTheRawException() {
        var mapper = mock(MediaFileMapper.class);
        var checkpoints = mock(AgentCheckpointService.class);
        var telemetry = new AgentTelemetry(null, new ObjectMapper());
        var service = new AiService(mapper, null, null, null, checkpoints, telemetry, null, null, null, null,
                new ModeRegistry());
        when(mapper.selectById(7L)).thenReturn(new MediaFile());
        String raw = "模拟模型原文，仅在隔离测试里使用";
        when(checkpoints.loadResult(7L, "核验地点", AnalysisMode.GENERAL)).thenThrow(new IllegalStateException(raw));
        var logger = (Logger) LoggerFactory.getLogger(AiService.class);
        var appender = new ListAppender<ILoggingEvent>();
        appender.start();
        logger.addAppender(appender);
        try {
            assertThrows(IllegalStateException.class, () -> service.asyncAnalyze(7L, "核验地点"));
            var failure = appender.list.stream()
                    .filter(event -> event.getFormattedMessage().contains("agent_analysis_failed"))
                    .findFirst().orElseThrow();
            assertTrue(failure.getFormattedMessage().contains("stage=VIDEO_CONTEXT errorType=IllegalStateException"));
            assertFalse(failure.getFormattedMessage().contains(raw));
            assertNull(failure.getThrowableProxy());
        } finally {
            logger.detachAppender(appender);
            appender.stop();
        }
    }
}
