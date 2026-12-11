package com.hurricache.utils;

import com.google.protobuf.ByteString;
import com.hurricache.client.intf.OrderedVariant;
import com.hurricache.client.intf.Variant;
import com.hurricache.grpc.BinaryPayload;
import com.hurricache.grpc.CompressedInfo;
import com.hurricache.grpc.Key;
import com.hurricache.grpc.KeyBinaryPayload;
import com.hurricache.grpc.OrderedKey;
import com.hurricache.grpc.OrderedValue;
import com.hurricache.grpc.UpdateValueResponse;
import com.hurricache.grpc.Value;
import com.hurricache.grpc.ValueResponse;
import com.hurricache.grpc.ValueType;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class CompressionUtilsTest {

    private static final int THRESHOLD = 128;

    private static byte[] bytes(int size, int fill) {
        byte[] data = new byte[size];
        for (int i = 0; i < size; i++) data[i] = (byte) (fill + i % 7);
        return data;
    }

    @Test
    void smallValueIsNotCompressed() {
        byte[] data = bytes(32, 1);
        Value value = CompressionUtils.compressIfNeeded(data, THRESHOLD).build();
        assertFalse(value.hasCompressionInfo());
        assertArrayEquals(data, CompressionUtils.decompressIfNeeded(value));
    }

    @Test
    void largeValueRoundTrips() {
        byte[] data = bytes(4096, 2);
        Value value = CompressionUtils.compressIfNeeded(data, THRESHOLD).build();
        assertTrue(value.hasCompressionInfo());
        assertTrue(value.getCompressionInfo().getEnabled());
        assertEquals(data.length, value.getCompressionInfo().getRawSize());
        assertArrayEquals(data, CompressionUtils.decompressIfNeeded(value));
    }

    @Test
    void nullThresholdDisablesCompression() {
        byte[] data = bytes(4096, 3);
        Value value = CompressionUtils.compressIfNeeded(data, null).build();
        assertFalse(value.hasCompressionInfo());
        assertArrayEquals(data, value.getValue().getPayload().toByteArray());
    }

    @Test
    void nullDataProducesEmptyPayload() {
        Value value = CompressionUtils.compressIfNeeded(null, THRESHOLD).build();
        assertEquals(0, value.getValue().getPayload().size());
        assertEquals(0, value.getValue().getSize());
    }

    @Test
    void keyCompressionRoundTrips() {
        byte[] data = bytes(4096, 4);
        Key compressed = CompressionUtils.compressKeyIfNeeded(data, 42, THRESHOLD).build();
        assertTrue(compressed.hasCompressionInfo());
        assertEquals(42, compressed.getClientId());

        Key plain = CompressionUtils.compressKeyIfNeeded(bytes(16, 5), 42, THRESHOLD).build();
        assertFalse(plain.hasCompressionInfo());
        assertEquals(42, plain.getClientId());
    }

    @Test
    void orderedKeyCompressionRoundTrips() {
        byte[] data = bytes(4096, 6);
        OrderedKey key = CompressionUtils.compressKeyIfNeeded(data, 99L, 7, THRESHOLD).build();
        assertEquals(99L, key.getOrder());
        assertEquals(7, key.getClientId());
        assertTrue(key.hasCompressionInfo());
        assertArrayEquals(data, CompressionUtils.decompressIfNeeded(key));

        OrderedKey plain = CompressionUtils.compressKeyIfNeeded(bytes(8, 7), 1L, null, THRESHOLD).build();
        assertFalse(plain.hasCompressionInfo());
        assertArrayEquals(bytes(8, 7), CompressionUtils.decompressIfNeeded(plain));
    }

    @Test
    void orderedValueRoundTrips() {
        byte[] data = bytes(4096, 8);
        OrderedValue value = CompressionUtils.compressIfNeeded(data, 55L, THRESHOLD).build();
        assertEquals(55L, value.getOrder());
        assertTrue(value.hasCompressionInfo());
        assertArrayEquals(data, CompressionUtils.decompressIfNeeded(value));
    }

    @Test
    void decompressValueResponse() {
        byte[] data = bytes(4096, 9);
        Value value = CompressionUtils.compressIfNeeded(data, THRESHOLD).build();
        ValueResponse response = ValueResponse.newBuilder().setValueUnordered(value).build();
        assertArrayEquals(data, CompressionUtils.decompressIfNeeded(response));
    }

    @Test
    void decompressUpdateValueResponseDependsOnResult() {
        byte[] data = bytes(4096, 10);
        Value value = CompressionUtils.compressIfNeeded(data, THRESHOLD).build();
        UpdateValueResponse ok = UpdateValueResponse.newBuilder().setResult(true).setValue(value).build();
        assertArrayEquals(data, CompressionUtils.decompressIfNeeded(ok));

        UpdateValueResponse failed = UpdateValueResponse.newBuilder().setResult(false).setValue(value).build();
        assertNull(CompressionUtils.decompressIfNeeded(failed));
    }

    @Test
    void toVariantIntDoubleBytes() {
        Value intValue = Value.newBuilder()
                .setValue(BinaryPayload.newBuilder().setIntPayload(11))
                .setValueType(ValueType.INT)
                .build();
        Variant v = CompressionUtils.decompressIfNeededToVariant(intValue);
        assertTrue(v.isInt());
        assertEquals(11L, v.longValue());

        Value doubleValue = Value.newBuilder()
                .setValue(BinaryPayload.newBuilder().setDoublePayload(1.5))
                .setValueType(ValueType.DOUBLE)
                .build();
        assertEquals(1.5, CompressionUtils.decompressIfNeededToVariant(doubleValue).doubleValue());

        byte[] data = bytes(2048, 12);
        Value bytesValue = CompressionUtils.compressIfNeeded(data, THRESHOLD)
                .setValueType(ValueType.BYTES).build();
        assertArrayEquals(data, CompressionUtils.decompressIfNeededToVariant(bytesValue).bytesValue());
    }

    @Test
    void toVariantAutoDetectsPayloadKind() {
        Value autoInt = Value.newBuilder()
                .setValue(BinaryPayload.newBuilder().setIntPayload(3))
                .setValueType(ValueType.AUTO)
                .build();
        assertTrue(CompressionUtils.decompressIfNeededToVariant(autoInt).isInt());

        Value autoDouble = Value.newBuilder()
                .setValue(BinaryPayload.newBuilder().setDoublePayload(0.25))
                .build();
        assertTrue(CompressionUtils.decompressIfNeededToVariant(autoDouble).isDouble());

        Value autoBytes = Value.newBuilder()
                .setValue(BinaryPayload.newBuilder().setPayload(ByteString.copyFrom(new byte[]{5})).setSize(1))
                .build();
        Variant v = CompressionUtils.decompressIfNeededToVariant(autoBytes);
        assertTrue(v.isBytes());
        assertArrayEquals(new byte[]{5}, v.bytesValue());
    }

    @Test
    void orderedToVariantKeepsOrder() {
        byte[] data = bytes(2048, 13);
        OrderedValue value = CompressionUtils.compressIfNeeded(data, 77L, THRESHOLD)
                .setValueType(ValueType.BYTES).build();
        OrderedVariant ov = CompressionUtils.decompressIfNeededToOrderedVariant(value);
        assertEquals(77L, ov.getOrder());
        assertArrayEquals(data, ov.variant().bytesValue());

        OrderedValue intValue = OrderedValue.newBuilder()
                .setOrder(5L)
                .setValue(BinaryPayload.newBuilder().setIntPayload(2))
                .setValueType(ValueType.INT)
                .build();
        OrderedVariant ovInt = CompressionUtils.decompressIfNeededToOrderedVariant(intValue);
        assertEquals(5L, ovInt.getOrder());
        assertEquals(2L, ovInt.variant().longValue());

        OrderedValue doubleValue = OrderedValue.newBuilder()
                .setOrder(6L)
                .setValue(BinaryPayload.newBuilder().setDoublePayload(9.5))
                .setValueType(ValueType.DOUBLE)
                .build();
        assertEquals(9.5, CompressionUtils.decompressIfNeededToOrderedVariant(doubleValue).variant().doubleValue());

        OrderedValue autoBytes = OrderedValue.newBuilder()
                .setOrder(7L)
                .setValue(BinaryPayload.newBuilder().setPayload(ByteString.copyFrom(new byte[]{1})).setSize(1))
                .build();
        assertArrayEquals(new byte[]{1}, CompressionUtils.decompressIfNeededToVariant(autoBytes).bytesValue());

        OrderedValue autoInt = OrderedValue.newBuilder()
                .setValue(BinaryPayload.newBuilder().setIntPayload(8))
                .build();
        assertEquals(8L, CompressionUtils.decompressIfNeededToVariant(autoInt).longValue());

        OrderedValue autoDouble = OrderedValue.newBuilder()
                .setValue(BinaryPayload.newBuilder().setDoublePayload(8.5))
                .build();
        assertEquals(8.5, CompressionUtils.decompressIfNeededToVariant(autoDouble).doubleValue());
    }

    @Test
    void keyPayloadExtractionUsesKeyBinaryPayload() {
        byte[] data = bytes(64, 14);
        Key key = Key.newBuilder()
                .setPayload(KeyBinaryPayload.newBuilder()
                        .setPayload(ByteString.copyFrom(data)).setSize(data.length))
                .build();
        assertArrayEquals(data, key.getPayload().getPayload().toByteArray());
    }

    @Test
    void corruptedCompressedDataFails() {
        Value broken = Value.newBuilder()
                .setValue(BinaryPayload.newBuilder()
                        .setPayload(ByteString.copyFrom(new byte[]{1, 2, 3})).setSize(3))
                .setCompressionInfo(CompressedInfo.newBuilder().setEnabled(true).setRawSize(100))
                .build();
        assertThrows(RuntimeException.class, () -> CompressionUtils.decompressIfNeeded(broken));
    }
}
