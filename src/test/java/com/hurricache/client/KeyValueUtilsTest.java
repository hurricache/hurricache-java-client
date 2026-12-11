package com.hurricache.client;

import com.google.protobuf.ByteString;
import com.hurricache.client.intf.KeyHintData;
import com.hurricache.client.intf.Variant;
import com.hurricache.grpc.BinaryPayload;
import com.hurricache.grpc.CreateRequest;
import com.hurricache.grpc.GetRequest;
import com.hurricache.grpc.Key;
import com.hurricache.grpc.OrderedKey;
import com.hurricache.grpc.OrderedValue;
import com.hurricache.grpc.UpdateValueResponse;
import com.hurricache.grpc.Value;
import com.hurricache.grpc.ValueResponse;
import com.hurricache.grpc.ValueType;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.*;

class KeyValueUtilsTest {

    private static Value intValue(long v) {
        return Value.newBuilder()
                .setValue(BinaryPayload.newBuilder().setIntPayload(v))
                .setValueType(ValueType.INT)
                .build();
    }

    private static Value doubleValue(double v) {
        return Value.newBuilder()
                .setValue(BinaryPayload.newBuilder().setDoublePayload(v))
                .setValueType(ValueType.DOUBLE)
                .build();
    }

    private static Value bytesValue(byte[] v) {
        return Value.newBuilder()
                .setValue(BinaryPayload.newBuilder().setPayload(ByteString.copyFrom(v)).setSize(v.length))
                .setValueType(ValueType.BYTES)
                .build();
    }

    @Test
    void toVariantFromValueResponseInt() {
        ValueResponse resp = ValueResponse.newBuilder().setValueUnordered(intValue(42)).build();
        Variant variant = KeyValueUtils.toVariant(resp);
        assertTrue(variant.isInt());
        assertEquals(42L, variant.longValue());
    }

    @Test
    void toVariantFromValueResponseDouble() {
        ValueResponse resp = ValueResponse.newBuilder().setValueUnordered(doubleValue(2.5)).build();
        Variant variant = KeyValueUtils.toVariant(resp);
        assertTrue(variant.isDouble());
        assertEquals(2.5, variant.doubleValue());
    }

    @Test
    void toVariantFromValueResponseBytes() {
        byte[] data = {1, 2, 3};
        ValueResponse resp = ValueResponse.newBuilder().setValueUnordered(bytesValue(data)).build();
        Variant variant = KeyValueUtils.toVariant(resp);
        assertTrue(variant.isBytes());
        assertArrayEquals(data, variant.bytesValue());
    }

    @Test
    void toVariantFromValueResponseAutoDetectsIntAndDouble() {
        Value autoInt = Value.newBuilder()
                .setValue(BinaryPayload.newBuilder().setIntPayload(7))
                .build();
        Variant v = KeyValueUtils.toVariant(ValueResponse.newBuilder().setValueUnordered(autoInt).build());
        assertTrue(v.isInt());
        assertEquals(7L, v.longValue());

        Value autoDouble = Value.newBuilder()
                .setValue(BinaryPayload.newBuilder().setDoublePayload(0.5))
                .build();
        v = KeyValueUtils.toVariant(ValueResponse.newBuilder().setValueUnordered(autoDouble).build());
        assertTrue(v.isDouble());
        assertEquals(0.5, v.doubleValue());
    }

    @Test
    void toVariantFromValueResponseEmptyIsNone() {
        Variant v = KeyValueUtils.toVariant(ValueResponse.getDefaultInstance());
        assertTrue(v.isNone());

        Value empty = Value.newBuilder().setValue(BinaryPayload.getDefaultInstance()).build();
        v = KeyValueUtils.toVariant(ValueResponse.newBuilder().setValueUnordered(empty).build());
        assertTrue(v.isNone());
    }

    @Test
    void toVariantFromUpdateValueResponse() {
        UpdateValueResponse resp = UpdateValueResponse.newBuilder().setValue(intValue(-3)).build();
        Variant v = KeyValueUtils.toVariant(resp);
        assertTrue(v.isInt());
        assertEquals(-3L, v.longValue());

        UpdateValueResponse dbl = UpdateValueResponse.newBuilder().setValue(doubleValue(1.25)).build();
        assertEquals(1.25, KeyValueUtils.toVariant(dbl).doubleValue());

        byte[] data = {9, 8};
        UpdateValueResponse bytes = UpdateValueResponse.newBuilder().setValue(bytesValue(data)).build();
        assertArrayEquals(data, KeyValueUtils.toVariant(bytes).bytesValue());

        Value empty = Value.newBuilder().setValue(BinaryPayload.getDefaultInstance()).build();
        assertTrue(KeyValueUtils.toVariant(UpdateValueResponse.newBuilder().setValue(empty).build()).isNone());
    }

    @Test
    void buildKeyCarriesHintAndClientId() {
        KeyHintData hint = KeyHintData.of(111, 222);
        Key key = KeyValueUtils.buildKey("k".getBytes(), hint, 5, 1 << 20);
        assertEquals(5, key.getClientId());
        assertTrue(key.hasKeyHint());
        assertEquals(111, key.getKeyHint().getStrongHash());
        assertEquals(222, key.getKeyHint().getWeakHash());
    }

    @Test
    void buildKeyWithoutHintHasNoKeyHint() {
        Key key = KeyValueUtils.buildKey("k".getBytes(), null, 5, 1 << 20);
        assertFalse(key.hasKeyHint());
    }

    @Test
    void buildKeyWithPartialHint() {
        Key strongOnly = KeyValueUtils.buildKey("k".getBytes(), KeyHintData.of(111, null), 0, 1 << 20);
        assertEquals(111, strongOnly.getKeyHint().getStrongHash());
        assertEquals(0, strongOnly.getKeyHint().getWeakHash());

        Key weakOnly = KeyValueUtils.buildKey("k".getBytes(), KeyHintData.of(null, 222), 0, 1 << 20);
        assertEquals(0, weakOnly.getKeyHint().getStrongHash());
        assertEquals(222, weakOnly.getKeyHint().getWeakHash());
    }

    @Test
    void buildGetReqWrapsKey() {
        GetRequest req = KeyValueUtils.buildGetReq("k".getBytes(), null, 3, 1 << 20);
        assertEquals(3, req.getKey().getClientId());
        assertArrayEquals("k".getBytes(), req.getKey().getPayload().getPayload().toByteArray());
    }

    @Test
    void buildAtomicCreateRequestLong() {
        CreateRequest req = KeyValueUtils.buildAtomicCreateRequest("k".getBytes(), null, 10L, null, 1, 1 << 20);
        assertEquals(ValueType.INT, req.getValue().getValueType());
        assertEquals(10L, req.getValue().getValue().getIntPayload());
        assertFalse(req.getValue().hasTtl());
    }

    @Test
    void buildAtomicCreateRequestLongWithTtl() {
        long before = System.currentTimeMillis();
        CreateRequest req = KeyValueUtils.buildAtomicCreateRequest("k".getBytes(), null, 10L,
                Duration.ofSeconds(30), 1, 1 << 20);
        assertTrue(req.getValue().hasTtl());
        long ttl = req.getValue().getTtl();
        assertTrue(ttl >= before + 29_000 && ttl <= before + 31_000, "ttl=" + ttl);
    }

    @Test
    void buildAtomicCreateRequestZeroTtlIsOmitted() {
        CreateRequest req = KeyValueUtils.buildAtomicCreateRequest("k".getBytes(), null, 10L,
                Duration.ZERO, 1, 1 << 20);
        assertFalse(req.getValue().hasTtl());
    }

    @Test
    void buildAtomicCreateRequestDouble() {
        CreateRequest req = KeyValueUtils.buildAtomicCreateRequest("k".getBytes(), null, 3.75, null, 1, 1 << 20);
        assertEquals(ValueType.DOUBLE, req.getValue().getValueType());
        assertEquals(3.75, req.getValue().getValue().getDoublePayload());
    }

    @Test
    void buildAtomicCreateRequestForContainerKey() {
        CreateRequest req = KeyValueUtils.buildAtomicCreateRequest("element".getBytes(), null,
                "container".getBytes(), 5L, null, 1, 1 << 20);
        assertEquals(ValueType.INT, req.getValue().getValueType());
        assertEquals(5L, req.getValue().getValue().getIntPayload());
        assertArrayEquals("container".getBytes(),
                req.getContainerKey().getContainerKey().getPayload().getPayload().toByteArray());

        CreateRequest dbl = KeyValueUtils.buildAtomicCreateRequest("element".getBytes(), null,
                "container".getBytes(), 6.5, null, 1, 1 << 20);
        assertEquals(ValueType.DOUBLE, dbl.getValue().getValueType());
        assertEquals(6.5, dbl.getValue().getValue().getDoublePayload());
    }

    @Test
    void buildAtomicCreateRequestForPosition() {
        CreateRequest req = KeyValueUtils.buildAtomicCreateRequest("k".getBytes(), null, 7L, 5L, null, 1, 1 << 20);
        assertEquals(7L, req.getContainerKey().getPos());
        assertEquals(5L, req.getValue().getValue().getIntPayload());

        CreateRequest dbl = KeyValueUtils.buildAtomicCreateRequest("k".getBytes(), null, 7L, 2.5, null, 1, 1 << 20);
        assertEquals(7L, dbl.getContainerKey().getPos());
        assertEquals(2.5, dbl.getValue().getValue().getDoublePayload());
    }

    @Test
    void createUnorderedKeyWithHint() {
        Key.Builder builder = KeyValueUtils.createUnorderedKey("k".getBytes(), KeyHintData.of(1, 2), 9, 1 << 20);
        assertEquals(9, builder.getClientId());
        assertEquals(1, builder.getKeyHint().getStrongHash());
        assertEquals(2, builder.getKeyHint().getWeakHash());
    }

    @Test
    void createOrderedKeySetsOrderAndHint() {
        OrderedKey.Builder builder = KeyValueUtils.createOrderedKey("k".getBytes(), KeyHintData.of(1, 2), 77L, 9, 1 << 20);
        assertEquals(77L, builder.getOrder());
        assertEquals(9, builder.getClientId());
        assertEquals(1, builder.getKeyHint().getStrongHash());

        OrderedKey.Builder noHint = KeyValueUtils.createOrderedKey("k".getBytes(), 5L, 9, 1 << 20);
        assertEquals(5L, noHint.getOrder());
        assertFalse(noHint.hasKeyHint());
    }

    @Test
    void createUnorderedValueAppliesTtl() {
        byte[] data = {1, 2, 3};
        Value.Builder noTtl = KeyValueUtils.createUnorderedValue(data, null, 1 << 20);
        assertFalse(noTtl.hasTtl());
        assertArrayEquals(data, noTtl.getValue().getPayload().toByteArray());

        Value.Builder withTtl = KeyValueUtils.createUnorderedValue(data, Duration.ofSeconds(10), 1 << 20);
        assertTrue(withTtl.hasTtl());
    }

    @Test
    void createOrderedValueSetsOrderAndTtl() {
        OrderedValue.Builder builder = KeyValueUtils.createOrderedValue(new byte[]{4}, 33L,
                Duration.ofSeconds(10), 1 << 20);
        assertEquals(33L, builder.getOrder());
        assertTrue(builder.hasTtl());
        assertArrayEquals(new byte[]{4}, builder.getValue().getPayload().toByteArray());
    }

    @Test
    void weakHashIsDeterministic() {
        byte[] data = "hurricache".getBytes();
        assertEquals(KeyValueUtils.weakHash(data), KeyValueUtils.weakHash(data));
    }

    @Test
    void weakHashDiffersForDifferentData() {
        assertNotEquals(KeyValueUtils.weakHash("key-a".getBytes()), KeyValueUtils.weakHash("key-b".getBytes()));
    }

    @Test
    void weakHashHandlesAllTailLengths() {
        // Lengths 0..9 exercise the 8-byte block loop and int/short/byte tails
        for (int len = 0; len <= 9; len++) {
            byte[] data = new byte[len];
            for (int i = 0; i < len; i++) data[i] = (byte) (i + 1);
            int h1 = KeyValueUtils.weakHash(data);
            int h2 = KeyValueUtils.weakHash(data.clone());
            assertEquals(h1, h2, "len=" + len);
        }
        byte[] longer = new byte[64];
        for (int i = 0; i < longer.length; i++) longer[i] = (byte) i;
        assertEquals(KeyValueUtils.weakHash(longer), KeyValueUtils.weakHash(longer.clone()));
    }
}
