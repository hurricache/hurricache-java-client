package com.hurricache.utils;

import com.google.protobuf.ByteString;
import com.hurricache.client.intf.OrderedPayload;
import com.hurricache.client.intf.Variant;
import com.hurricache.grpc.BatchValueResponse;
import com.hurricache.grpc.BinaryPayload;
import com.hurricache.grpc.KeyBinaryPayload;
import com.hurricache.grpc.OrderedKey;
import com.hurricache.grpc.Value;
import com.hurricache.grpc.ValueType;
import org.junit.jupiter.api.Test;

import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;

class StreamBatchOrderedMapVariantObserverTest {

    private static OrderedKey key(byte[] bytes, long order) {
        return OrderedKey.newBuilder().setOrder(order)
                .setPayload(KeyBinaryPayload.newBuilder()
                        .setPayload(ByteString.copyFrom(bytes)).setSize(bytes.length))
                .build();
    }

    private static Value value(ValueType type, BinaryPayload payload) {
        return Value.newBuilder().setValueType(type).setValue(payload).build();
    }

    @Test
    void pairsOrderedKeysWithVariants() {
        CompletableFuture<Map<OrderedPayload, Variant>> future = new CompletableFuture<>();
        StreamBatchOrderedMapVariantObserver observer = new StreamBatchOrderedMapVariantObserver(future);
        observer.onNext(BatchValueResponse.newBuilder()
                .addKeyOrdered(key(new byte[]{1}, 10L))
                .addKeyOrdered(key(new byte[]{2}, 20L))
                .addValueUnordered(value(ValueType.INT, BinaryPayload.newBuilder().setIntPayload(100).build()))
                .addValueUnordered(value(ValueType.DOUBLE, BinaryPayload.newBuilder().setDoublePayload(0.5).build()))
                .build());
        observer.onCompleted();

        Map<OrderedPayload, Variant> result = future.join();
        assertEquals(2, result.size());
        assertEquals(100L, result.get(OrderedPayload.of(new byte[]{1}, 10L)).longValue());
        assertEquals(0.5, result.get(OrderedPayload.of(new byte[]{2}, 20L)).doubleValue());
    }

    @Test
    void bytesAndNoneVariants() {
        CompletableFuture<Map<OrderedPayload, Variant>> future = new CompletableFuture<>();
        StreamBatchOrderedMapVariantObserver observer = new StreamBatchOrderedMapVariantObserver(future);
        observer.onNext(BatchValueResponse.newBuilder()
                .addKeyOrdered(key(new byte[]{1}, 1L))
                .addKeyOrdered(key(new byte[]{2}, 2L))
                .addValueUnordered(value(ValueType.BYTES, BinaryPayload.newBuilder()
                        .setPayload(ByteString.copyFrom(new byte[]{7})).setSize(1).build()))
                .addValueUnordered(value(ValueType.AUTO, BinaryPayload.getDefaultInstance()))
                .build());
        observer.onCompleted();

        Map<OrderedPayload, Variant> result = future.join();
        assertArrayEquals(new byte[]{7}, result.get(OrderedPayload.of(new byte[]{1}, 1L)).bytesValue());
        assertTrue(result.get(OrderedPayload.of(new byte[]{2}, 2L)).isNone());
    }

    @Test
    void propagatesErrorAndHandlesEmpty() {
        CompletableFuture<Map<OrderedPayload, Variant>> failed = new CompletableFuture<>();
        new StreamBatchOrderedMapVariantObserver(failed).onError(new RuntimeException("boom"));
        assertTrue(failed.isCompletedExceptionally());

        CompletableFuture<Map<OrderedPayload, Variant>> empty = new CompletableFuture<>();
        new StreamBatchOrderedMapVariantObserver(empty).onCompleted();
        assertTrue(empty.join().isEmpty());
    }
}
