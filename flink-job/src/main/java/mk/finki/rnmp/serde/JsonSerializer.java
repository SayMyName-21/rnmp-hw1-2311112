package mk.finki.rnmp.serde;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.api.common.serialization.SerializationSchema;

public class JsonSerializer<T> implements SerializationSchema<T> {
    private transient ObjectMapper mapper;

    @Override
    public void open(InitializationContext context) {
        mapper = new ObjectMapper();
    }

    @Override
    public byte[] serialize(T element) {
        try {
            if (mapper == null) {
                mapper = new ObjectMapper();
            }
            return mapper.writeValueAsBytes(element);
        } catch (Exception e) {
            throw new IllegalStateException("JSON serialization failed for " + element, e);
        }
    }
}
