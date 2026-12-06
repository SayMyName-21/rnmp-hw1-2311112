package mk.finki.rnmp.serde;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import mk.finki.rnmp.model.SensorReading;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.StandardCharsets;

public class SensorReadingDeserializer implements DeserializationSchema<SensorReading> {
    private static final Logger LOG = LoggerFactory.getLogger(SensorReadingDeserializer.class);
    private transient ObjectMapper mapper;

    @Override
    public void open(InitializationContext context) {
        mapper = new ObjectMapper().configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);
    }

    @Override
    public SensorReading deserialize(byte[] message) {
        if (message == null) {
            return null;
        }
        try {
            if (mapper == null) {
                open(null);
            }
            SensorReading r = mapper.readValue(message, SensorReading.class);
            return r.sensorId == null ? null : r;
        } catch (Exception e) {
            LOG.warn("Skipping malformed record: {}", new String(message, StandardCharsets.UTF_8), e);
            return null;
        }
    }

    @Override
    public boolean isEndOfStream(SensorReading next) {
        return false;
    }

    @Override
    public TypeInformation<SensorReading> getProducedType() {
        return TypeInformation.of(SensorReading.class);
    }
}
