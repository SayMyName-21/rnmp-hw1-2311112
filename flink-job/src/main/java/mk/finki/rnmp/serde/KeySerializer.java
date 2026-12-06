package mk.finki.rnmp.serde;

import org.apache.flink.api.common.serialization.SerializationSchema;

import java.nio.charset.StandardCharsets;
import java.util.function.Function;

public class KeySerializer<T> implements SerializationSchema<T> {
    private final SerializableKey<T> key;

    public KeySerializer(SerializableKey<T> key) {
        this.key = key;
    }

    @Override
    public byte[] serialize(T element) {
        String k = key.apply(element);
        return k == null ? null : k.getBytes(StandardCharsets.UTF_8);
    }

    public interface SerializableKey<T> extends Function<T, String>, java.io.Serializable {
    }
}
