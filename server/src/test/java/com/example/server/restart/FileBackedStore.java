package com.example.server.restart;

import com.example.server.entity.FailedAnalysisTask;
import com.example.server.entity.MediaFile;
import com.example.server.mapper.AgentCheckpointMapper;
import com.example.server.mapper.FailedAnalysisTaskMapper;
import com.example.server.mapper.MediaFileMapper;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Callable;

/**
 * 仅供 ISOLATED_RESTART 测试使用的跨 JVM 文件持久化存储：
 * 使用 OS 文件锁 + 原子替换模拟独立进程的持久化 MySQL 行，进程崩溃后内存与缓存完全清零。
 */
public final class FileBackedStore {

    private final Path dir;
    private final Path lockFile;
    private final Path checkpointsFile;
    private final Path mediaFile;
    private final Path failedTasksFile;
    private final Path eventsFile;
    private final Path dlqSendsFile;
    private final ObjectMapper mapper;

    public FileBackedStore(Path dir) throws IOException {
        this.dir = dir;
        Files.createDirectories(dir);
        this.lockFile = dir.resolve("store.lock");
        this.checkpointsFile = dir.resolve("checkpoints.json");
        this.mediaFile = dir.resolve("media.json");
        this.failedTasksFile = dir.resolve("failed-tasks.json");
        this.eventsFile = dir.resolve("events.jsonl");
        this.dlqSendsFile = dir.resolve("dlq-sends.jsonl");
        this.mapper = new ObjectMapper().registerModule(new JavaTimeModule());
    }

    public ObjectMapper mapper() {
        return mapper;
    }

    public AgentCheckpointMapper checkpointMapper() {
        return new FileCheckpointMapper();
    }

    public MediaFileMapper mediaMapper() {
        return (MediaFileMapper) Proxy.newProxyInstance(
                MediaFileMapper.class.getClassLoader(),
                new Class<?>[]{MediaFileMapper.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "selectById" -> selectMedia((Long) args[0]);
                    case "insert" -> {
                        saveMedia((MediaFile) args[0]);
                        yield 1;
                    }
                    case "updateById" -> {
                        saveMedia((MediaFile) args[0]);
                        yield 1;
                    }
                    case "toString" -> "FileBackedMediaFileMapper";
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == args[0];
                    default -> throw new UnsupportedOperationException("Unsupported MediaFileMapper method: " + method.getName());
                });
    }

    public FailedAnalysisTaskMapper failedTaskMapper() {
        return (FailedAnalysisTaskMapper) Proxy.newProxyInstance(
                FailedAnalysisTaskMapper.class.getClassLoader(),
                new Class<?>[]{FailedAnalysisTaskMapper.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "insert" -> {
                        insertFailedTask((FailedAnalysisTask) args[0]);
                        yield 1;
                    }
                    case "selectById" -> selectFailedTask((Long) args[0]);
                    case "selectList" -> listFailedTasks();
                    case "updateById" -> updateFailedTask((FailedAnalysisTask) args[0]);
                    case "toString" -> "FileBackedFailedAnalysisTaskMapper";
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == args[0];
                    default -> throw new UnsupportedOperationException("Unsupported FailedAnalysisTaskMapper method: " + method.getName());
                });
    }

    public void saveMedia(MediaFile media) {
        withLock(() -> {
            Map<String, MediaFile> all = readMap(mediaFile, new TypeReference<>() { });
            all.put(String.valueOf(media.getId()), media);
            writeAtomic(mediaFile, all);
            return null;
        });
    }

    public MediaFile selectMedia(Long id) {
        if (id == null) return null;
        return withLock(() -> readMap(mediaFile, new TypeReference<Map<String, MediaFile>>() { })
                .get(String.valueOf(id)));
    }

    public List<FailedAnalysisTask> listFailedTasks() {
        return withLock(() -> new ArrayList<>(
                readMap(failedTasksFile, new TypeReference<Map<String, FailedAnalysisTask>>() { }).values()));
    }

    private void insertFailedTask(FailedAnalysisTask task) {
        withLock(() -> {
            Map<String, FailedAnalysisTask> all = readMap(failedTasksFile, new TypeReference<>() { });
            long nextId = all.values().stream()
                    .map(FailedAnalysisTask::getId)
                    .filter(java.util.Objects::nonNull)
                    .mapToLong(Long::longValue)
                    .max().orElse(0L) + 1L;
            if (task.getId() == null) task.setId(nextId);
            all.put(String.valueOf(task.getId()), task);
            writeAtomic(failedTasksFile, all);
            return null;
        });
    }

    private FailedAnalysisTask selectFailedTask(Long id) {
        if (id == null) return null;
        return withLock(() -> readMap(failedTasksFile, new TypeReference<Map<String, FailedAnalysisTask>>() { })
                .get(String.valueOf(id)));
    }

    private int updateFailedTask(FailedAnalysisTask task) {
        return withLock(() -> {
            Map<String, FailedAnalysisTask> all = readMap(failedTasksFile, new TypeReference<>() { });
            if (task.getId() == null || !all.containsKey(String.valueOf(task.getId()))) return 0;
            all.put(String.valueOf(task.getId()), task);
            writeAtomic(failedTasksFile, all);
            return 1;
        });
    }

    public void appendEvent(RecordedEvent event) {
        withLock(() -> {
            String line = mapper.writeValueAsString(event) + "\n";
            Files.writeString(eventsFile, line, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            return null;
        });
    }

    public List<RecordedEvent> readEvents() {
        return withLock(() -> {
            if (!Files.exists(eventsFile)) return List.of();
            List<RecordedEvent> list = new ArrayList<>();
            for (String line : Files.readAllLines(eventsFile)) {
                if (!line.isBlank()) list.add(mapper.readValue(line, RecordedEvent.class));
            }
            return list;
        });
    }

    public void recordDlqSend(String topic, Object payload) {
        withLock(() -> {
            String line = mapper.writeValueAsString(Map.of(
                    "topic", topic == null ? "" : topic,
                    "payload", payload == null ? "" : payload)) + "\n";
            Files.writeString(dlqSendsFile, line, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
            return null;
        });
    }

    public List<Map<String, Object>> readDlqSends() {
        return withLock(() -> {
            if (!Files.exists(dlqSendsFile)) return List.of();
            List<Map<String, Object>> list = new ArrayList<>();
            for (String line : Files.readAllLines(dlqSendsFile)) {
                if (!line.isBlank()) {
                    list.add(mapper.readValue(line, new TypeReference<Map<String, Object>>() { }));
                }
            }
            return list;
        });
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record StoredRow(Long mediaId, String checkpointKey, String stage, String payload) { }

    @JsonIgnoreProperties(ignoreUnknown = true)
    public record RecordedEvent(
            long pid,
            String timestamp,
            String state,
            String stage,
            String messageId,
            String revisionId,
            Long seq,
            String message
    ) { }

    private final class FileCheckpointMapper implements AgentCheckpointMapper {
        private String rowKey(Long mediaId, String key) {
            return mediaId + "::" + key;
        }

        @Override
        public String findPayload(Long mediaId, String checkpointKey) {
            return withLock(() -> {
                StoredRow row = readRows().get(rowKey(mediaId, checkpointKey));
                return row == null ? null : row.payload();
            });
        }

        @Override
        public String findPayloadForUpdate(Long mediaId, String checkpointKey) {
            return findPayload(mediaId, checkpointKey);
        }

        @Override
        public String findStage(Long mediaId, String checkpointKey) {
            return withLock(() -> {
                StoredRow row = readRows().get(rowKey(mediaId, checkpointKey));
                return row == null ? null : row.stage();
            });
        }

        @Override
        public List<CheckpointRow> findByKeyPrefix(String prefix) {
            return withLock(() -> readRows().values().stream()
                    .filter(r -> r.checkpointKey().startsWith(prefix))
                    .map(r -> new CheckpointRow(r.mediaId(), r.checkpointKey(), r.stage(), r.payload()))
                    .toList());
        }

        @Override
        public int insertIfAbsent(Long mediaId, String checkpointKey, String stage, String payload) {
            return withLock(() -> {
                Map<String, StoredRow> rows = readRows();
                String k = rowKey(mediaId, checkpointKey);
                if (rows.containsKey(k)) return 0;
                rows.put(k, new StoredRow(mediaId, checkpointKey, stage, payload));
                writeAtomic(checkpointsFile, rows);
                return 1;
            });
        }

        @Override
        public void upsert(Long mediaId, String checkpointKey, String stage, String payload) {
            withLock(() -> {
                Map<String, StoredRow> rows = readRows();
                rows.put(rowKey(mediaId, checkpointKey), new StoredRow(mediaId, checkpointKey, stage, payload));
                writeAtomic(checkpointsFile, rows);
                return null;
            });
        }

        @Override
        public void deleteByPrefix(Long mediaId, String prefix) {
            withLock(() -> {
                Map<String, StoredRow> rows = readRows();
                rows.entrySet().removeIf(e -> e.getValue().mediaId().equals(mediaId)
                        && e.getValue().checkpointKey().startsWith(prefix));
                writeAtomic(checkpointsFile, rows);
                return null;
            });
        }

        @Override
        public void delete(Long mediaId, String checkpointKey) {
            withLock(() -> {
                Map<String, StoredRow> rows = readRows();
                rows.remove(rowKey(mediaId, checkpointKey));
                writeAtomic(checkpointsFile, rows);
                return null;
            });
        }

        @Override
        public void deleteByMediaId(Long mediaId) {
            withLock(() -> {
                Map<String, StoredRow> rows = readRows();
                rows.entrySet().removeIf(e -> e.getValue().mediaId().equals(mediaId));
                writeAtomic(checkpointsFile, rows);
                return null;
            });
        }

        private Map<String, StoredRow> readRows() throws IOException {
            return readMap(checkpointsFile, new TypeReference<>() { });
        }
    }

    private <T> Map<String, T> readMap(Path file, TypeReference<Map<String, T>> type) throws IOException {
        if (!Files.exists(file) || Files.size(file) == 0) return new LinkedHashMap<>();
        return mapper.readValue(file.toFile(), type);
    }

    private void writeAtomic(Path target, Object data) throws IOException {
        Path tmp = target.resolveSibling(target.getFileName() + "." + ProcessHandle.current().pid() + "." + System.nanoTime() + ".tmp");
        mapper.writerWithDefaultPrettyPrinter().writeValue(tmp.toFile(), data);
        try {
            Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.ATOMIC_MOVE);
        } catch (IOException atomicUnsupported) {
            Files.move(tmp, target, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    private <T> T withLock(Callable<T> action) {
        try (FileChannel channel = FileChannel.open(lockFile,
                StandardOpenOption.CREATE, StandardOpenOption.WRITE);
             FileLock ignored = channel.lock()) {
            return action.call();
        } catch (RuntimeException e) {
            throw e;
        } catch (Exception e) {
            throw new IllegalStateException("FileBackedStore IO failure", e);
        }
    }
}
