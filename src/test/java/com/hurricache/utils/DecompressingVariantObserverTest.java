package com.hurricache.utils;

import com.google.protobuf.ByteString;
import com.hurricache.client.intf.Variant;
import com.hurricache.grpc.BinaryPayload;
import com.hurricache.grpc.OrderedValue;
import com.hurricache.grpc.Value;
import com.hurricache.grpc.ValueResponse;
import com.hurricache.grpc.ValueType;
import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;

class DecompressingVariantObserverTest {

    @Test
    void unorderedIntValue() {
        CompletableFuture<Variant> future = new CompletableFuture<>();
        DecompressingVariantObserver observer = new DecompressingVariantObserver(future);
        observer.onNext(ValueResponse.newBuilder()
                .setValueUnordered(Value.newBuilder()
                        .setValueType(ValueType.INT)
                        .setValue(BinaryPayload.newBuilder().setIntPayload(9)))
                .build());
        observer.onCompleted();
        assertEquals(9L, future.join().longValue());
    }

    @Test
    void orderedBytesValue() {
        CompletableFuture<Variant> future = new CompletableFuture<>();
        DecompressingVariantObserver observer = new DecompressingVariantObserver(future);
        observer.onNext(ValueResponse.newBuilder()
                .setValueOrdered(OrderedValue.newBuilder()
                        .setValueType(ValueType.BYTES)
                        .setValue(BinaryPayload.newBuilder()
                                .setPayload(ByteString.copyFrom(new byte[]{4, 5})).setSize(2))
                        .setOrder(1L))
                .build());
        observer.onCompleted();
        assertArrayEquals(new byte[]{4, 5}, future.join().bytesValue());
    }

    @Test
    void emptyResponseYieldsNone() {
        CompletableFuture<Variant> future = new CompletableFuture<>();
        DecompressingVariantObserver observer = new DecompressingVariantObserver(future);
        observer.onNext(ValueResponse.getDefaultInstance());
        observer.onCompleted();
        assertTrue(future.join().isNone());
    }
}
