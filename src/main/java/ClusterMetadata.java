import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

/**
 * __cluster_metadata 로그에서 토픽과 파티션 정보를 읽는다.
 *
 * <pre>
 * 로그          = record batch 여러 개
 * record batch  = batch header + record 여러 개
 * record value  = frame_version + type + version + type별 필드
 * </pre>
 */
public final class ClusterMetadata {
  private static final int TOPIC_RECORD = 2;
  private static final int PARTITION_RECORD = 3;

  // batch_length 다음부터 records_count 앞까지의 길이:
  // partition_leader_epoch(4) magic(1) crc(4) attributes(2) last_offset_delta(4)
  // base_timestamp(8) max_timestamp(8) producer_id(8) producer_epoch(2) base_sequence(4)
  private static final int RECORD_COUNT_POSITION = 45;

  public record Partition(
      int index, int leaderId, int leaderEpoch, List<Integer> replicas, List<Integer> isr) {}

  private final Map<String, UUID> topicIds = new HashMap<>();
  // topic_id -> (partition_index -> Partition). TreeMap이라 partition_index 순서로 정렬된다.
  private final Map<UUID, TreeMap<Integer, Partition>> partitions = new HashMap<>();

  private ClusterMetadata() {}

  // 로그 파일이 없으면 토픽이 하나도 없는 것으로 본다.
  public static ClusterMetadata load(Path logFile) throws IOException {
    ClusterMetadata metadata = new ClusterMetadata();
    if (Files.exists(logFile)) {
      metadata.readLog(ByteBuffer.wrap(Files.readAllBytes(logFile)));
    }
    return metadata;
  }

  // 없는 토픽이면 null
  public UUID topicId(String topicName) {
    return topicIds.get(topicName);
  }

  // 없는 토픽 ID면 null
  public String topicName(UUID topicId) {
    for (Map.Entry<String, UUID> topic : topicIds.entrySet()) {
      if (topic.getValue().equals(topicId)) {
        return topic.getKey();
      }
    }
    return null;
  }

  public Collection<Partition> partitionsOf(UUID topicId) {
    TreeMap<Integer, Partition> found = partitions.get(topicId);
    return found == null ? List.of() : found.values();
  }

  private void readLog(ByteBuffer log) {
    // 각 batch의 시작: base_offset(8) + batch_length(4)
    while (log.remaining() >= Long.BYTES + Integer.BYTES) {
      log.getLong(); // base_offset
      int batchLength = log.getInt();
      if (batchLength > log.remaining()) {
        break; // 아직 다 쓰이지 않은 batch
      }
      readBatch(log.slice(log.position(), batchLength));
      log.position(log.position() + batchLength);
    }
  }

  private void readBatch(ByteBuffer batch) {
    batch.position(RECORD_COUNT_POSITION);
    int recordCount = batch.getInt();
    for (int i = 0; i < recordCount; i++) {
      int length = ByteUtils.readVarint(batch);
      int end = batch.position() + length;
      readRecord(batch);
      batch.position(end); // 안 읽은 필드가 있어도 다음 record로 이동한다.
    }
  }

  private void readRecord(ByteBuffer record) {
    record.get();                 // attributes
    ByteUtils.readVarint(record); // timestamp_delta (값은 안 쓰고 건너뛴다)
    ByteUtils.readVarint(record); // offset_delta
    int keyLength = ByteUtils.readVarint(record);
    record.position(record.position() + Math.max(keyLength, 0)); // key가 null이면 -1
    int valueLength = ByteUtils.readVarint(record);
    if (valueLength > 0) {
      readValue(record);
    }
  }

  private void readValue(ByteBuffer value) {
    int frameVersion = ByteUtils.readUnsignedVarint(value);
    if (frameVersion != 1) {
      return; // 메타데이터 record가 아니다. (예: control record)
    }
    int type = ByteUtils.readUnsignedVarint(value);
    ByteUtils.readUnsignedVarint(value); // version

    if (type == TOPIC_RECORD) {
      String name = readCompactString(value);
      topicIds.put(name, ByteUtils.readUuid(value));
    } else if (type == PARTITION_RECORD) {
      readPartition(value);
    }
  }

  private void readPartition(ByteBuffer value) {
    int index = value.getInt();
    UUID topicId = ByteUtils.readUuid(value);
    List<Integer> replicas = readInt32Array(value);
    List<Integer> isr = readInt32Array(value);
    readInt32Array(value); // removing_replicas
    readInt32Array(value); // adding_replicas
    int leaderId = value.getInt();
    int leaderEpoch = value.getInt();
    // 뒤의 필드(partition_epoch, directories 등)는 응답에 쓰지 않는다.

    partitions.computeIfAbsent(topicId, id -> new TreeMap<>())
        .put(index, new Partition(index, leaderId, leaderEpoch, replicas, isr));
  }

  private static String readCompactString(ByteBuffer buffer) {
    byte[] bytes = new byte[ByteUtils.readUnsignedVarint(buffer) - 1]; // 길이 + 1로 저장됨
    buffer.get(bytes);
    return new String(bytes, StandardCharsets.UTF_8);
  }

  private static List<Integer> readInt32Array(ByteBuffer buffer) {
    int count = ByteUtils.readUnsignedVarint(buffer) - 1; // 개수 + 1로 저장됨
    List<Integer> values = new ArrayList<>();
    for (int i = 0; i < count; i++) {
      values.add(buffer.getInt());
    }
    return values;
  }
}
