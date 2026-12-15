package ru.yandex.practicum.kafka.serializer;

import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificDatumWriter;
import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.serialization.Serializer;

import java.io.ByteArrayOutputStream;
import java.io.IOException;

public class AvroSerializer implements Serializer<SpecificRecord> {
    @Override
    public byte[] serialize(String topic, SpecificRecord event) {
        if (event == null) {
            return null;
        }
        try (var output = new ByteArrayOutputStream()) {
            var encoder = EncoderFactory.get().directBinaryEncoder(output, null);
            new SpecificDatumWriter<SpecificRecord>(event.getSchema()).write(event, encoder);
            encoder.flush();
            return output.toByteArray();
        } catch (IOException e) {
            throw new SerializationException("Cannot encode event for " + topic, e);
        }
    }
}
