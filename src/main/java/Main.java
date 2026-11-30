import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

public class Main {
  private static final short FETCH = 1;
  private static final short API_VERSIONS = 18;
  private static final short DESCRIBE_TOPIC_PARTITIONS = 75;
  private static final short UNKNOWN_TOPIC_OR_PARTITION = 3;

  // 로컬에서 시험할 때는 -Dmetadata.log=<파일>로 바꿀 수 있다.
  private static final Path METADATA_LOG = Path.of(System.getProperty("metadata.log",
      "/tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log"));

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
          case FETCH -> fetch(correlationId);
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
    ByteUtils.writeInt8(message, 4);          // api_keys 배열 길이 = 실제 3개 + 1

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

  // Fetch v16 응답. 아직은 요청의 topics가 비어 있는 경우만 다루므로 요청 body를 읽지 않는다.
  private static ByteArrayOutputStream fetch(int correlationId) {
    ByteArrayOutputStream message = new ByteArrayOutputStream();

    // --- header v1 ---
    ByteUtils.writeInt32(message, correlationId);
    ByteUtils.writeInt8(message, 0);          // TAG_BUFFER (empty)

    // --- body ---
    ByteUtils.writeInt32(message, 0);         // throttle_time_ms
    ByteUtils.writeInt16(message, 0);         // error_code
    ByteUtils.writeInt32(message, 0);         // session_id: 0 = fetch session 없음
    ByteUtils.writeInt8(message, 1);          // responses: 빈 배열
    ByteUtils.writeInt8(message, 0);          // TAG_BUFFER (empty)
    return message;
  }

  // 요청받은 토픽의 정보를 클러스터 메타데이터에서 찾아 응답한다.
  // COMPACT_ARRAY, COMPACT_STRING의 길이(실제 길이 + 1)는 unsigned varint인데,
  // 여기서는 127 이하라고 보고 1바이트만 읽고 쓴다.
  private static ByteArrayOutputStream describeTopicPartitions(byte[] request, int correlationId)
      throws IOException {
    ClusterMetadata metadata = ClusterMetadata.load(METADATA_LOG);

    // 요청 header v2: ... correlation_id(4~7) + client_id(INT16 길이 + 문자열) + TAG_BUFFER
    int offset = 8;
    short clientIdLength = ByteUtils.readInt16(request, offset);
    offset += Short.BYTES + Math.max(clientIdLength, 0); // client_id가 null이면 길이가 -1
    offset += 1;                                         // TAG_BUFFER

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
