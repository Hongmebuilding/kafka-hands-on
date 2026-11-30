import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

public class Main {
  private static final short PRODUCE = 0;
  private static final short FETCH = 1;
  private static final short API_VERSIONS = 18;
  private static final short DESCRIBE_TOPIC_PARTITIONS = 75;
  private static final short UNKNOWN_TOPIC_OR_PARTITION = 3;
  private static final short UNKNOWN_TOPIC_ID = 100;

  // 로컬에서 시험할 때는 -Dmetadata.log=<파일>로 바꿀 수 있다.
  private static final Path METADATA_LOG = Path.of(System.getProperty("metadata.log",
      "/tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log"));
  // 파티션 로그가 있는 디렉터리. 로컬에서 시험할 때는 -Dlog.dir=<디렉터리>로 바꿀 수 있다.
  private static final Path LOG_DIR =
      Path.of(System.getProperty("log.dir", "/tmp/kraft-combined-logs"));

  public static void main(String[] args){
    System.err.println("Logs from your program will appear here!");

    int port = 9092;
    try (ServerSocket serverSocket = new ServerSocket(port)) {
      serverSocket.setReuseAddress(true);

      while(true) {
        Socket clientSocket = serverSocket.accept();
        // 클라이언트마다 스레드를 만들어, 바로 다음 연결을 받을 수 있게 한다.
        new Thread(() -> handleClient(clientSocket)).start();
      }
    } catch (IOException e) {
      System.out.println("IOException: " + e.getMessage());
    }
  }

  // 클라이언트 하나의 요청을 연결이 끊길 때까지 처리한다.
  private static void handleClient(Socket clientSocket) {
    try (clientSocket) {
      InputStream in = clientSocket.getInputStream();
      OutputStream out = clientSocket.getOutputStream();

      while(true) {
        // message_size(4바이트)를 먼저 읽고, 그 길이만큼 요청을 읽는다.
        byte[] sizeBytes = in.readNBytes(Integer.BYTES);
        if (sizeBytes.length < Integer.BYTES) {
          break; // 클라이언트가 연결을 끊음
        }
        int requestSize = ByteUtils.readInt32(sizeBytes, 0);
        byte[] request = in.readNBytes(requestSize);
        if (request.length < requestSize) {
          break; // 요청을 보내는 도중에 연결이 끊김
        }

        // 요청(message_size 제외): api_key(0~1) + api_version(2~3) + correlation_id(4~7)
        short apiKey = ByteUtils.readInt16(request, 0);
        short apiVersion = ByteUtils.readInt16(request, 2);
        int correlationId = ByteUtils.readInt32(request, 4);

        // api_key에 따라 응답(header + body)을 만든다.
        ByteArrayOutputStream message = switch (apiKey) {
          case PRODUCE -> produce(request, correlationId);
          case FETCH -> fetch(request, correlationId);
          case DESCRIBE_TOPIC_PARTITIONS -> describeTopicPartitions(request, correlationId);
          default -> apiVersions(apiVersion, correlationId);
        };

        // --- 응답 조립: message_size + header + body ---
        ByteArrayOutputStream response = new ByteArrayOutputStream();
        ByteUtils.writeInt32(response, message.size()); // message_size
        message.writeTo(response);                      // header + body

        response.writeTo(out);
        out.flush();
      }
    } catch (IOException e) {
      System.out.println("IOException: " + e.getMessage());
    }
  }

  private static ByteArrayOutputStream apiVersions(short apiVersion, int correlationId) {
    // 지원 범위: 0~4. 아니면 error_code 35 (UNSUPPORTED_VERSION)
    short errorCode = (apiVersion >= 0 && apiVersion <= 4) ? (short) 0 : (short) 35;

    ByteArrayOutputStream message = new ByteArrayOutputStream();

    // --- header v0 ---
    ByteUtils.writeInt32(message, correlationId);

    // --- body ---
    ByteUtils.writeInt16(message, errorCode); // error_code
    ByteUtils.writeInt8(message, 5);          // api_keys 배열 길이 = 실제 4개 + 1

    ByteUtils.writeInt16(message, PRODUCE);
    ByteUtils.writeInt16(message, 0);         //   min_version
    ByteUtils.writeInt16(message, 11);        //   max_version
    ByteUtils.writeInt8(message, 0);          //   TAG_BUFFER (empty)

    ByteUtils.writeInt16(message, FETCH);
    ByteUtils.writeInt16(message, 0);         //   min_version
    ByteUtils.writeInt16(message, 16);        //   max_version
    ByteUtils.writeInt8(message, 0);          //   TAG_BUFFER (empty)

    ByteUtils.writeInt16(message, API_VERSIONS);
    ByteUtils.writeInt16(message, 0);         //   min_version
    ByteUtils.writeInt16(message, 4);         //   max_version
    ByteUtils.writeInt8(message, 0);          //   TAG_BUFFER (empty)

    ByteUtils.writeInt16(message, DESCRIBE_TOPIC_PARTITIONS);
    ByteUtils.writeInt16(message, 0);         //   min_version
    ByteUtils.writeInt16(message, 0);         //   max_version
    ByteUtils.writeInt8(message, 0);          //   TAG_BUFFER (empty)

    ByteUtils.writeInt32(message, 0);         // throttle_time_ms
    ByteUtils.writeInt8(message, 0);          // TAG_BUFFER (empty)
    return message;
  }

  // 요청 header v2: ... correlation_id(4~7) + client_id(INT16 길이 + 문자열) + TAG_BUFFER
  // header 다음, 즉 body가 시작하는 위치를 돌려준다.
  private static int bodyOffset(byte[] request) {
    int offset = 8;
    short clientIdLength = ByteUtils.readInt16(request, offset);
    offset += Short.BYTES + Math.max(clientIdLength, 0); // client_id가 null이면 길이가 -1
    return offset + 1;                                   // TAG_BUFFER
  }

  // Produce v11 응답. 클러스터 메타데이터에 있는 토픽·파티션이면 record batch를 저장하고
  // 성공을, 아니면 error_code 3을 돌려준다.
  private static ByteArrayOutputStream produce(byte[] request, int correlationId)
      throws IOException {
    ClusterMetadata metadata = ClusterMetadata.load(METADATA_LOG);

    int offset = bodyOffset(request);
    ByteBuffer body = ByteBuffer.wrap(request, offset, request.length - offset);
    ByteUtils.skipCompactBytes(body);         // transactional_id
    body.getShort();                          // acks
    body.getInt();                            // timeout_ms

    ByteArrayOutputStream message = new ByteArrayOutputStream();

    // --- header v1 ---
    ByteUtils.writeInt32(message, correlationId);
    ByteUtils.writeInt8(message, 0);          // TAG_BUFFER (empty)

    // --- body ---
    int topicCount = ByteUtils.readUnsignedVarint(body) - 1; // 요청의 topics 배열 길이
    ByteUtils.writeUnsignedVarint(message, topicCount + 1);  // responses 배열 길이
    for (int i = 0; i < topicCount; i++) {
      writeProduceTopic(message, body, metadata);
    }

    ByteUtils.writeInt32(message, 0);         // throttle_time_ms (Fetch와 달리 배열 뒤에 온다)
    ByteUtils.writeInt8(message, 0);          // TAG_BUFFER (empty)
    return message;
  }

  // 요청에서 topic 하나를 읽고, 그에 대한 응답 항목을 쓴다.
  private static void writeProduceTopic(
      ByteArrayOutputStream message, ByteBuffer request, ClusterMetadata metadata)
      throws IOException {
    String topicName = ByteUtils.readCompactString(request);
    UUID topicId = metadata.topicId(topicName); // 없는 토픽이면 null
    int partitionCount = ByteUtils.readUnsignedVarint(request) - 1;

    ByteUtils.writeCompactString(message, topicName);
    ByteUtils.writeUnsignedVarint(message, partitionCount + 1); // partitions 배열 길이
    for (int i = 0; i < partitionCount; i++) {
      int partitionIndex = request.getInt();
      byte[] records = ByteUtils.readCompactBytes(request);
      request.get();                          // 요청 partition의 TAG_BUFFER
      boolean exists = metadata.hasPartition(topicId, partitionIndex);
      if (exists && records.length > 0) {
        appendRecords(topicName, partitionIndex, records);
      }
      writeProducePartition(message, partitionIndex, exists);
    }
    request.get();                            // 요청 topic의 TAG_BUFFER
    ByteUtils.writeInt8(message, 0);          // TAG_BUFFER (empty)
  }

  private static void writeProducePartition(
      ByteArrayOutputStream message, int partitionIndex, boolean exists) {
    ByteUtils.writeInt32(message, partitionIndex); // index
    ByteUtils.writeInt16(message, exists ? 0 : UNKNOWN_TOPIC_OR_PARTITION); // error_code
    ByteUtils.writeInt64(message, exists ? 0 : -1); // base_offset
    ByteUtils.writeInt64(message, -1);             // log_append_time_ms
    ByteUtils.writeInt64(message, exists ? 0 : -1); // log_start_offset
    ByteUtils.writeInt8(message, 1);               // record_errors: 빈 배열
    ByteUtils.writeInt8(message, 0);               // error_message: null
    ByteUtils.writeInt8(message, 0);               // TAG_BUFFER (empty)
  }

  // Fetch v16 응답. 요청한 토픽과 파티션마다 로그 파일의 record batch를 돌려준다.
  // fetch_offset은 아직 보지 않고 항상 파일 전체를 보낸다.
  private static ByteArrayOutputStream fetch(byte[] request, int correlationId)
      throws IOException {
    ClusterMetadata metadata = ClusterMetadata.load(METADATA_LOG);

    // topics 앞의 고정 길이 필드(21바이트)는 쓰지 않으므로 건너뛴다.
    // max_wait_ms(4) min_bytes(4) max_bytes(4) isolation_level(1) session_id(4) session_epoch(4)
    int offset = bodyOffset(request) + 21;
    ByteBuffer body = ByteBuffer.wrap(request, offset, request.length - offset);

    ByteArrayOutputStream message = new ByteArrayOutputStream();

    // --- header v1 ---
    ByteUtils.writeInt32(message, correlationId);
    ByteUtils.writeInt8(message, 0);          // TAG_BUFFER (empty)

    // --- body ---
    ByteUtils.writeInt32(message, 0);         // throttle_time_ms
    ByteUtils.writeInt16(message, 0);         // error_code
    ByteUtils.writeInt32(message, 0);         // session_id: 0 = fetch session 없음

    int topicCount = ByteUtils.readUnsignedVarint(body) - 1; // 요청의 topics 배열 길이
    ByteUtils.writeInt8(message, topicCount + 1);            // responses 배열 길이
    for (int i = 0; i < topicCount; i++) {
      writeFetchTopic(message, body, metadata);
    }

    ByteUtils.writeInt8(message, 0);          // TAG_BUFFER (empty)
    return message;
  }

  // 요청에서 topic 하나를 읽고, 그에 대한 응답 항목을 쓴다.
  private static void writeFetchTopic(
      ByteArrayOutputStream message, ByteBuffer request, ClusterMetadata metadata)
      throws IOException {
    UUID topicId = ByteUtils.readUuid(request);
    String topicName = metadata.topicName(topicId); // 없는 토픽이면 null
    boolean unknown = topicName == null;
    short errorCode = unknown ? UNKNOWN_TOPIC_ID : 0;
    int partitionCount = ByteUtils.readUnsignedVarint(request) - 1;

    ByteUtils.writeUuid(message, topicId);
    ByteUtils.writeInt8(message, partitionCount + 1); // partitions 배열 길이
    for (int i = 0; i < partitionCount; i++) {
      int partitionIndex = request.getInt();
      // 나머지 29바이트는 건너뛴다: current_leader_epoch(4) fetch_offset(8)
      // last_fetched_epoch(4) log_start_offset(8) partition_max_bytes(4) TAG_BUFFER(1)
      request.position(request.position() + 29);
      byte[] records = unknown ? new byte[0] : readRecords(topicName, partitionIndex);
      writeFetchPartition(message, partitionIndex, errorCode, records);
    }
    request.get();                            // 요청 topic의 TAG_BUFFER
    ByteUtils.writeInt8(message, 0);          // TAG_BUFFER (empty)
  }

  private static Path partitionLog(String topicName, int partitionIndex) {
    return LOG_DIR.resolve(topicName + "-" + partitionIndex)
        .resolve("00000000000000000000.log");
  }

  // 파티션 로그 파일의 내용(record batch들)을 그대로 읽는다. 파일이 없으면 빈 배열.
  private static byte[] readRecords(String topicName, int partitionIndex) throws IOException {
    Path logFile = partitionLog(topicName, partitionIndex);
    return Files.exists(logFile) ? Files.readAllBytes(logFile) : new byte[0];
  }

  // record batch를 파티션 로그 파일 끝에 그대로 덧붙인다. 파일과 디렉터리가 없으면 만든다.
  // synchronized: 여러 클라이언트 스레드가 동시에 써서 batch가 섞이지 않게 한다.
  private static synchronized void appendRecords(
      String topicName, int partitionIndex, byte[] records) throws IOException {
    Path logFile = partitionLog(topicName, partitionIndex);
    Files.createDirectories(logFile.getParent());
    Files.write(logFile, records, StandardOpenOption.CREATE, StandardOpenOption.APPEND);
  }

  private static void writeFetchPartition(
      ByteArrayOutputStream message, int partitionIndex, short errorCode, byte[] records) {
    ByteUtils.writeInt32(message, partitionIndex); // partition_index
    ByteUtils.writeInt16(message, errorCode);      // error_code
    ByteUtils.writeInt64(message, 0);              // high_watermark
    ByteUtils.writeInt64(message, 0);              // last_stable_offset
    ByteUtils.writeInt64(message, 0);              // log_start_offset
    ByteUtils.writeInt8(message, 1);               // aborted_transactions: 빈 배열
    ByteUtils.writeInt32(message, -1);             // preferred_read_replica: 없음
    // records: COMPACT_RECORDS = (바이트 수 + 1)을 unsigned varint로 쓰고, 이어서 내용
    ByteUtils.writeUnsignedVarint(message, records.length + 1);
    message.writeBytes(records);
    ByteUtils.writeInt8(message, 0);               // TAG_BUFFER (empty)
  }

  // 요청받은 토픽의 정보를 클러스터 메타데이터에서 찾아 응답한다.
  // COMPACT_ARRAY, COMPACT_STRING의 길이(실제 길이 + 1)는 unsigned varint인데,
  // 여기서는 127 이하라고 보고 1바이트만 읽고 쓴다.
  private static ByteArrayOutputStream describeTopicPartitions(byte[] request, int correlationId)
      throws IOException {
    ClusterMetadata metadata = ClusterMetadata.load(METADATA_LOG);

    int offset = bodyOffset(request);

    ByteArrayOutputStream message = new ByteArrayOutputStream();

    // --- header v1 ---
    ByteUtils.writeInt32(message, correlationId);
    ByteUtils.writeInt8(message, 0);          // TAG_BUFFER (empty)

    // --- body ---
    ByteUtils.writeInt32(message, 0);         // throttle_time_ms

    List<String> topicNames = readTopicNames(request, offset);
    Collections.sort(topicNames);             // 응답의 topics는 이름의 알파벳 순서여야 한다.

    ByteUtils.writeInt8(message, topicNames.size() + 1); // topics 배열 길이
    for (String topicName : topicNames) {
      writeTopic(message, topicName, metadata);
    }

    ByteUtils.writeInt8(message, -1);         // next_cursor: null
    ByteUtils.writeInt8(message, 0);          // TAG_BUFFER (empty)
    return message;
  }

  // 요청의 topics 배열(offset부터 시작)에 담긴 토픽 이름을 요청 순서대로 읽는다.
  private static List<String> readTopicNames(byte[] request, int offset) {
    int topicCount = request[offset++] - 1;   // 요청의 topics 배열 길이
    List<String> topicNames = new ArrayList<>();
    for (int i = 0; i < topicCount; i++) {
      int nameLength = request[offset++] - 1;
      topicNames.add(new String(request, offset, nameLength, StandardCharsets.UTF_8));
      offset += nameLength + 1;               // 요청의 topic_name + TAG_BUFFER
    }
    return topicNames;
  }

  private static void writeTopic(
      ByteArrayOutputStream message, String topicName, ClusterMetadata metadata) {
    UUID topicId = metadata.topicId(topicName); // 없는 토픽이면 null
    boolean unknown = topicId == null;
    Collection<ClusterMetadata.Partition> partitions =
        unknown ? List.of() : metadata.partitionsOf(topicId);
    byte[] name = topicName.getBytes(StandardCharsets.UTF_8);

    ByteUtils.writeInt16(message, unknown ? UNKNOWN_TOPIC_OR_PARTITION : 0); // error_code
    ByteUtils.writeInt8(message, name.length + 1);
    message.writeBytes(name);                 // topic_name
    ByteUtils.writeUuid(message, unknown ? new UUID(0, 0) : topicId); // topic_id
    ByteUtils.writeInt8(message, 0);          // is_internal: false
    ByteUtils.writeInt8(message, partitions.size() + 1); // partitions 배열 길이
    for (ClusterMetadata.Partition partition : partitions) {
      writePartition(message, partition);
    }
    ByteUtils.writeInt32(message, 0);         // topic_authorized_operations
    ByteUtils.writeInt8(message, 0);          // TAG_BUFFER (empty)
  }

  private static void writePartition(
      ByteArrayOutputStream message, ClusterMetadata.Partition partition) {
    ByteUtils.writeInt16(message, 0);                       // error_code
    ByteUtils.writeInt32(message, partition.index());       // partition_index
    ByteUtils.writeInt32(message, partition.leaderId());    // leader_id
    ByteUtils.writeInt32(message, partition.leaderEpoch()); // leader_epoch
    writeInt32Array(message, partition.replicas());         // replica_nodes
    writeInt32Array(message, partition.isr());              // isr_nodes
    ByteUtils.writeInt8(message, 1);                        // eligible_leader_replicas: 빈 배열
    ByteUtils.writeInt8(message, 1);                        // last_known_elr: 빈 배열
    ByteUtils.writeInt8(message, 1);                        // offline_replicas: 빈 배열
    ByteUtils.writeInt8(message, 0);                        // TAG_BUFFER (empty)
  }

  private static void writeInt32Array(ByteArrayOutputStream message, List<Integer> values) {
    ByteUtils.writeInt8(message, values.size() + 1);
    for (int value : values) {
      ByteUtils.writeInt32(message, value);
    }
  }
}
