package com.hurricache.utils;

import com.google.protobuf.ByteString;
import com.hurricache.client.intf.Variant;
import com.hurricache.grpc.BatchValueResponse;
import com.hurricache.grpc.BinaryPayload;
import com.hurricache.grpc.Value;
import com.hurricache.grpc.ValueType;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import static org.junit.jupiter.api.Assertions.*;

class StreamBatchVariantObserverTest {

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
    void collectsVariantsAcrossBatches() {
        CompletableFuture<List<Variant>> future = new CompletableFuture<>();
        StreamBatchVariantObserver observer = new StreamBatchVariantObserver(future);
        observer.onNext(BatchValueResponse.newBuilder()
                .addValueUnordered(intValue(1))
                .addValueUnordered(doubleValue(0.5))
                .build());
        observer.onNext(BatchValueResponse.newBuilder()
                .addValueUnordered(bytesValue(new byte[]{7}))
                .build());
        observer.onCompleted();

        List<Variant> result = future.join();
        assertEquals(3, result.size());
        assertEquals(1L, result.get(0).longValue());
        assertEquals(0.5, result.get(1).doubleValue());
        assertArrayEquals(new byte[]{7}, result.get(2).bytesValue());
    }

    @Test
    void autoTypeDetectsIntDoubleBytesAndNone() {
        CompletableFuture<List<Variant>> future = new CompletableFuture<>();
        StreamBatchVariantObserver observer = new StreamBatchVariantObserver(future);
        observer.onNext(BatchValueResponse.newBuilder()
                .addValueUnordered(Value.newBuilder()
                        .setValue(BinaryPayload.newBuilder().setIntPayload(3)).build())
                .addValueUnordered(Value.newBuilder()
                        .setValue(BinaryPayload.newBuilder().setDoublePayload(2.5)).build())
                .addValueUnordered(Value.newBuilder()
                        .setValue(BinaryPayload.newBuilder()
                                .setPayload(ByteString.copyFrom(new byte[]{1})).setSize(1)).build())
                .addValueUnordered(Value.newBuilder()
                        .setValue(BinaryPayload.getDefaultInstance()).build())
                .build());
        observer.onCompleted();

        List<Variant> result = future.join();
        assertTrue(result.get(0).isInt());
        assertTrue(result.get(1).isDouble());
        assertTrue(result.get(2).isBytes());
        assertTrue(result.get(3).isNone());
    }

    @Test
    void errorCompletesExceptionally() {
        CompletableFuture<List<Variant>> future = new CompletableFuture<>();
        StreamBatchVariantObserver observer = new StreamBatchVariantObserver(future);
        RuntimeException failure = new RuntimeException("stream failed");
        observer.onError(failure);
        assertTrue(future.isCompletedExceptionally());
        ExecutionException e = assertThrows(ExecutionException.class, future::get);
        assertSame(failure, e.getCause());
    }

    @Test
    void emptyStreamCompletesWithEmptyList() {
        CompletableFuture<List<Variant>> future = new CompletableFuture<>();
        new StreamBatchVariantObserver(future).onCompleted();
        assertTrue(future.join().isEmpty());
    }
}
