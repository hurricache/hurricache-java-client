package com.hurricache.utils;

import com.google.protobuf.ByteString;
import com.hurricache.client.intf.Payload;
import com.hurricache.client.intf.Variant;
import com.hurricache.grpc.BatchValueResponse;
import com.hurricache.grpc.BinaryPayload;
import com.hurricache.grpc.Key;
import com.hurricache.grpc.KeyBinaryPayload;
import com.hurricache.grpc.OrderedValue;
import com.hurricache.grpc.Value;
import com.hurricache.grpc.ValueType;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import static org.junit.jupiter.api.Assertions.*;

class StreamBatchVariantObserversTest {

    private static Key key(byte[] bytes) {
        return Key.newBuilder()
                .setPayload(KeyBinaryPayload.newBuilder()
                        .setPayload(ByteString.copyFrom(bytes)).setSize(bytes.length))
                .build();
    }

    private static Value value(ValueType type, BinaryPayload payload) {
        return Value.newBuilder().setValueType(type).setValue(payload).build();
    }

    @Test
    void orderedVariantObserverCollectsTypedValues() {
        CompletableFuture<List<Variant>> future = new CompletableFuture<>();
        StreamBatchOrderedVariantObserver observer = new StreamBatchOrderedVariantObserver(future);
        observer.onNext(BatchValueResponse.newBuilder()
                .addValueOrdered(OrderedValue.newBuilder()
                        .setValueType(ValueType.INT)
                        .setValue(BinaryPayload.newBuilder().setIntPayload(4))
                        .setOrder(1L))
                .addValueOrdered(OrderedValue.newBuilder()
                        .setValueType(ValueType.DOUBLE)
                        .setValue(BinaryPayload.newBuilder().setDoublePayload(2.5))
                        .setOrder(2L))
                .addValueOrdered(OrderedValue.newBuilder()
                        .setValueType(ValueType.BYTES)
                        .setValue(BinaryPayload.newBuilder()
                                .setPayload(ByteString.copyFrom(new byte[]{3})).setSize(1))
                        .setOrder(3L))
                .addValueOrdered(OrderedValue.newBuilder()
                        .setValue(BinaryPayload.getDefaultInstance())
                        .setOrder(4L))
                .build());
        observer.onCompleted();

        List<Variant> result = future.join();
        assertEquals(4, result.size());
        assertEquals(4L, result.get(0).longValue());
        assertEquals(2.5, result.get(1).doubleValue());
        assertArrayEquals(new byte[]{3}, result.get(2).bytesValue());
        assertTrue(result.get(3).isNone());
    }

    @Test
    void orderedVariantObserverPropagatesError() {
        CompletableFuture<List<Variant>> future = new CompletableFuture<>();
        StreamBatchOrderedVariantObserver observer = new StreamBatchOrderedVariantObserver(future);
        RuntimeException failure = new RuntimeException("boom");
        observer.onError(failure);
        ExecutionException e = assertThrows(ExecutionException.class, future::get);
        assertSame(failure, e.getCause());
    }

    @Test
    void orderedVariantObserverEmptyStream() {
        CompletableFuture<List<Variant>> future = new CompletableFuture<>();
        new StreamBatchOrderedVariantObserver(future).onCompleted();
        assertTrue(future.join().isEmpty());
    }

    @Test
    void mapVariantObserverPairsKeysWithVariants() {
        CompletableFuture<Map<Payload, Variant>> future = new CompletableFuture<>();
        StreamBatchMapVariantObserver observer = new StreamBatchMapVariantObserver(future);
        observer.onNext(BatchValueResponse.newBuilder()
                .addKeyUnordered(key(new byte[]{1}))
                .addValueUnordered(value(ValueType.INT, BinaryPayload.newBuilder().setIntPayload(10).build()))
                .build());
        observer.onNext(BatchValueResponse.newBuilder()
                .addKeyUnordered(key(new byte[]{2}))
                .addValueUnordered(value(ValueType.BYTES, BinaryPayload.newBuilder()
                        .setPayload(ByteString.copyFrom(new byte[]{20})).setSize(1).build()))
                .build());
        observer.onCompleted();

        Map<Payload, Variant> result = future.join();
        assertEquals(2, result.size());
        assertEquals(10L, result.get(Payload.of(new byte[]{1})).longValue());
        assertArrayEquals(new byte[]{20}, result.get(Payload.of(new byte[]{2})).bytesValue());
    }

    @Test
    void mapVariantObserverPropagatesError() {
        CompletableFuture<Map<Payload, Variant>> future = new CompletableFuture<>();
        StreamBatchMapVariantObserver observer = new StreamBatchMapVariantObserver(future);
        observer.onError(new RuntimeException("boom"));
        assertTrue(future.isCompletedExceptionally());
    }

    @Test
    void mapVariantObserverEmptyStream() {
        CompletableFuture<Map<Payload, Variant>> future = new CompletableFuture<>();
        new StreamBatchMapVariantObserver(future).onCompleted();
        assertTrue(future.join().isEmpty());
    }

    @Test
    void streamingObserverLatchCountsDownOnCompleteAndError() throws Exception {
        java.util.concurrent.CountDownLatch latch = new java.util.concurrent.CountDownLatch(2);
        List<String> seen = new java.util.ArrayList<>();
        StreamingObserverLatch<String> observer = new StreamingObserverLatch<>(seen::add, latch);
        observer.onNext("a");
        observer.onCompleted();
        observer.onError(new RuntimeException("ignored"));
        assertEquals(List.of("a"), seen);
        assertEquals(0, latch.getCount());
    }
}
