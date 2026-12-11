package com.hurricache.utils;

import com.google.protobuf.ByteString;
import com.hurricache.client.intf.OrderedVariant;
import com.hurricache.client.intf.Variant;
import com.hurricache.grpc.BinaryPayload;
import com.hurricache.grpc.Key;
import com.hurricache.grpc.OrderedKey;
import com.hurricache.grpc.OrderedValue;
import com.hurricache.grpc.Value;
import com.hurricache.grpc.ValueResponse;
import com.hurricache.grpc.ValueType;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Direct tests for the LZ4 codec (CompressionUtils dispatches to it when
 * - hurricache.compression=lz4; the default gzip path is covered by
 * CompressionUtilsTest).
 */
class LZ4CompressionUtilsTest {

    private static final int THRESHOLD = 128;

    private static byte[] bytes(int size, int fill) {
        byte[] data = new byte[size];
        for (int i = 0; i < size; i++) data[i] = (byte) (fill + i % 7);
        return data;
    }

    @Test
    void largeValueRoundTrips() {
        byte[] data = bytes(4096, 1);
        Value value = LZ4CompressionUtils.compressIfNeeded(data, THRESHOLD).build();
        assertTrue(value.hasCompressionInfo());
        assertArrayEquals(data, LZ4CompressionUtils.decompressIfNeeded(value));
    }

    @Test
    void smallValueIsNotCompressed() {
        byte[] data = bytes(16, 2);
        Value value = LZ4CompressionUtils.compressIfNeeded(data, THRESHOLD).build();
        assertFalse(value.hasCompressionInfo());
        assertArrayEquals(data, LZ4CompressionUtils.decompressIfNeeded(value));
    }

    @Test
    void nullThresholdDisablesCompression() {
        Value value = LZ4CompressionUtils.compressIfNeeded(bytes(4096, 3), null).build();
        assertFalse(value.hasCompressionInfo());
    }

    @Test
    void keyRoundTrips() {
        byte[] data = bytes(4096, 4);
        Key key = LZ4CompressionUtils.compressKeyIfNeeded(data, 9, THRESHOLD).build();
        assertTrue(key.hasCompressionInfo());
        assertEquals(9, key.getClientId());

        Key plain = LZ4CompressionUtils.compressKeyIfNeeded(bytes(8, 5), 9, THRESHOLD).build();
        assertFalse(plain.hasCompressionInfo());
    }

    @Test
    void orderedKeyAndValueRoundTrip() {
        byte[] data = bytes(4096, 6);
        OrderedKey key = LZ4CompressionUtils.compressKeyIfNeeded(data, 33L, 9, THRESHOLD).build();
        assertEquals(33L, key.getOrder());
        assertArrayEquals(data, LZ4CompressionUtils.decompressIfNeeded(
                OrderedValue.newBuilder()
                        .setValue(BinaryPayload.newBuilder()
                                .setPayload(key.getPayload().getPayload())
                                .setSize(key.getPayload().getSize()))
                        .setCompressionInfo(key.getCompressionInfo())
                        .build()));

        OrderedValue value = LZ4CompressionUtils.compressIfNeeded(data, 44L, THRESHOLD).build();
        assertEquals(44L, value.getOrder());
        assertArrayEquals(data, LZ4CompressionUtils.decompressIfNeeded(value));
    }

    @Test
    void decompressValueResponse() {
        byte[] data = bytes(4096, 7);
        Value value = LZ4CompressionUtils.compressIfNeeded(data, THRESHOLD).build();
        ValueResponse response = ValueResponse.newBuilder().setValueUnordered(value).build();
        assertArrayEquals(data, LZ4CompressionUtils.decompressIfNeeded(response));
    }

    @Test
    void toVariantHandlesAllKinds() {
        Value intValue = Value.newBuilder()
                .setValue(BinaryPayload.newBuilder().setIntPayload(3))
                .setValueType(ValueType.INT)
                .build();
        assertEquals(3L, LZ4CompressionUtils.decompressIfNeededToVariant(intValue).longValue());

        Value doubleValue = Value.newBuilder()
                .setValue(BinaryPayload.newBuilder().setDoublePayload(0.5))
                .setValueType(ValueType.DOUBLE)
                .build();
        assertEquals(0.5, LZ4CompressionUtils.decompressIfNeededToVariant(doubleValue).doubleValue());

        byte[] data = bytes(2048, 8);
        Value bytesValue = LZ4CompressionUtils.compressIfNeeded(data, THRESHOLD)
                .setValueType(ValueType.BYTES).build();
        Variant v = LZ4CompressionUtils.decompressIfNeededToVariant(bytesValue);
        assertArrayEquals(data, v.bytesValue());

        Value autoInt = Value.newBuilder()
                .setValue(BinaryPayload.newBuilder().setIntPayload(9))
                .build();
        assertEquals(9L, LZ4CompressionUtils.decompressIfNeededToVariant(autoInt).longValue());

        Value autoDouble = Value.newBuilder()
                .setValue(BinaryPayload.newBuilder().setDoublePayload(9.5))
                .build();
        assertEquals(9.5, LZ4CompressionUtils.decompressIfNeededToVariant(autoDouble).doubleValue());
    }

    @Test
    void orderedVariantKeepsOrder() {
        byte[] data = bytes(2048, 9);
        OrderedValue value = LZ4CompressionUtils.compressIfNeeded(data, 66L, THRESHOLD)
                .setValueType(ValueType.BYTES).build();
        OrderedVariant ov = LZ4CompressionUtils.decompressIfNeededToOrderedVariant(value);
        assertEquals(66L, ov.getOrder());
        assertArrayEquals(data, ov.variant().bytesValue());

        OrderedValue autoBytes = OrderedValue.newBuilder()
                .setValue(BinaryPayload.newBuilder()
                        .setPayload(ByteString.copyFrom(new byte[]{4})).setSize(1))
                .build();
        assertArrayEquals(new byte[]{4}, LZ4CompressionUtils.decompressIfNeededToVariant(autoBytes).bytesValue());
    }
}
