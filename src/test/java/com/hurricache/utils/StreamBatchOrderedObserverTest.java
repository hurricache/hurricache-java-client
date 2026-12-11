package com.hurricache.utils;

import com.google.protobuf.ByteString;
import com.hurricache.client.intf.OrderedVariant;
import com.hurricache.grpc.BatchValueResponse;
import com.hurricache.grpc.BinaryPayload;
import com.hurricache.grpc.BoolResponse;
import com.hurricache.grpc.OrderedValue;
import com.hurricache.grpc.ValueType;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;

class StreamBatchOrderedObserverTest {

    private static OrderedValue ordered(ValueType type, BinaryPayload payload, long order) {
        return OrderedValue.newBuilder()
                .setValueType(type)
                .setValue(payload)
                .setOrder(order)
                .build();
    }

    @Test
    void collectsTypedValuesWithOrder() {
        CompletableFuture<List<OrderedVariant>> future = new CompletableFuture<>();
        StreamBatchOrderedObserver observer = new StreamBatchOrderedObserver(future);
        observer.onNext(BatchValueResponse.newBuilder()
                .addValueOrdered(ordered(ValueType.INT, BinaryPayload.newBuilder().setIntPayload(5).build(), 10L))
                .addValueOrdered(ordered(ValueType.DOUBLE, BinaryPayload.newBuilder().setDoublePayload(1.5).build(), 20L))
                .addValueOrdered(ordered(ValueType.BYTES,
                        BinaryPayload.newBuilder().setPayload(ByteString.copyFrom(new byte[]{9})).setSize(1).build(), 30L))
                .build());
        observer.onCompleted();

        List<OrderedVariant> result = future.join();
        assertEquals(3, result.size());
        assertEquals(5L, result.get(0).variant().longValue());
        assertEquals(10L, result.get(0).getOrder());
        assertEquals(1.5, result.get(1).variant().doubleValue());
        assertEquals(20L, result.get(1).getOrder());
        assertArrayEquals(new byte[]{9}, result.get(2).variant().bytesValue());
        assertEquals(30L, result.get(2).getOrder());
    }

    @Test
    void autoTypeYieldsNoneVariant() {
        CompletableFuture<List<OrderedVariant>> future = new CompletableFuture<>();
        StreamBatchOrderedObserver observer = new StreamBatchOrderedObserver(future);
        observer.onNext(BatchValueResponse.newBuilder()
                .addValueOrdered(OrderedValue.newBuilder()
                        .setValueType(ValueType.AUTO)
                        .setValue(BinaryPayload.getDefaultInstance())
                        .setOrder(1L))
                .build());
        observer.onCompleted();
        assertTrue(future.join().get(0).variant().isNone());
    }

    @Test
    void emptyStreamCompletesWithEmptyList() {
        CompletableFuture<List<OrderedVariant>> future = new CompletableFuture<>();
        new StreamBatchOrderedObserver(future).onCompleted();
        assertTrue(future.join().isEmpty());
    }

    @Test
    void booleanObserverAccumulates() {
        CompletableFuture<List<Boolean>> future = new CompletableFuture<>();
        StreamBatchOrderedObserver.BooleanObserver observer =
                new StreamBatchOrderedObserver.BooleanObserver(future);
        observer.onNext(BoolResponse.newBuilder().setValue(false).build());
        observer.onNext(BoolResponse.newBuilder().setValue(true).build());
        observer.onCompleted();
        assertEquals(List.of(false, true), future.join());
    }
}
