import java.io.ByteArrayOutputStream;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.UUID;

/**
 * Kafka 프로토콜의 정수 타입(big-endian)을 읽고 쓰는 유틸.
 * shift 연산과 bit mask는 이 클래스 안에서만 사용한다.
 */
public final class ByteUtils {
  private ByteUtils() {}

  public static short readInt16(byte[] buffer, int offset) {
    return (short) (((buffer[offset] & 0xFF) << 8)
        | (buffer[offset + 1] & 0xFF));
  }

  public static int readInt32(byte[] buffer, int offset) {
    return ((buffer[offset] & 0xFF) << 24)
        | ((buffer[offset + 1] & 0xFF) << 16)
        | ((buffer[offset + 2] & 0xFF) << 8)
        | (buffer[offset + 3] & 0xFF);
  }

  // ByteArrayOutputStream.write(int)는 하위 8비트만 쓰므로 mask가 필요 없다.
  public static void writeInt8(ByteArrayOutputStream out, int value) {
    out.write(value);
  }

  public static void writeInt16(ByteArrayOutputStream out, int value) {
    writeInt8(out, value >> 8);
    writeInt8(out, value);
  }

  public static void writeInt32(ByteArrayOutputStream out, int value) {
    writeInt16(out, value >> 16);
    writeInt16(out, value);
  }

  public static void writeUuid(ByteArrayOutputStream out, UUID value) {
    writeInt64(out, value.getMostSignificantBits());
    writeInt64(out, value.getLeastSignificantBits());
  }

  public static void writeInt64(ByteArrayOutputStream out, long value) {
    writeInt32(out, (int) (value >> 32));
    writeInt32(out, (int) value);
  }

  public static UUID readUuid(ByteBuffer buffer) {
    long mostSignificant = buffer.getLong();
    long leastSignificant = buffer.getLong();
    return new UUID(mostSignificant, leastSignificant);
  }

  // unsigned varint: 한 바이트에 7비트씩, 낮은 자리부터 담는다.
  // 최상위 비트가 1이면 다음 바이트가 이어진다.
  public static int readUnsignedVarint(ByteBuffer buffer) {
    int value = 0;
    int shift = 0;
    byte current;
    do {
      current = buffer.get();
      value |= (current & 0x7F) << shift;
      shift += 7;
    } while (current < 0);
    return value;
  }

  public static void writeUnsignedVarint(ByteArrayOutputStream out, int value) {
    while ((value & ~0x7F) != 0) {        // 7비트에 다 담기지 않으면
      writeInt8(out, value | 0x80);       // 낮은 7비트 + "다음 바이트 있음" 표시
      value >>>= 7;
    }
    writeInt8(out, value);
  }

  // COMPACT_STRING = (바이트 수 + 1)을 unsigned varint로 쓰고, 이어서 UTF-8 내용
  public static String readCompactString(ByteBuffer buffer) {
    byte[] bytes = new byte[readUnsignedVarint(buffer) - 1];
    buffer.get(bytes);
    return new String(bytes, StandardCharsets.UTF_8);
  }

  public static void writeCompactString(ByteArrayOutputStream out, String value) {
    byte[] bytes = value.getBytes(StandardCharsets.UTF_8);
    writeUnsignedVarint(out, bytes.length + 1);
    out.writeBytes(bytes);
  }

  // COMPACT_NULLABLE_STRING, COMPACT_RECORDS처럼 (길이 + 1)로 시작하는 값을 건너뛴다.
  // null이면 앞의 값이 0이고 내용이 없다.
  public static void skipCompactBytes(ByteBuffer buffer) {
    int length = readUnsignedVarint(buffer) - 1;
    buffer.position(buffer.position() + Math.max(length, 0));
  }

  // COMPACT_RECORDS처럼 (길이 + 1)로 시작하는 값의 내용을 읽는다. null이면 빈 배열.
  public static byte[] readCompactBytes(ByteBuffer buffer) {
    byte[] bytes = new byte[Math.max(readUnsignedVarint(buffer) - 1, 0)];
    buffer.get(bytes);
    return bytes;
  }

  // signed varint(zigzag): 0, -1, 1, -2, ... 를 0, 1, 2, 3, ... 으로 저장한다.
  public static int readVarint(ByteBuffer buffer) {
    int raw = readUnsignedVarint(buffer);
    return (raw >>> 1) ^ -(raw & 1);
  }
}
