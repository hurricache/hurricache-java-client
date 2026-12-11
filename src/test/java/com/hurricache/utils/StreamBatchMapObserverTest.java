package com.hurricache.utils;

import com.google.protobuf.ByteString;
import com.hurricache.client.intf.Payload;
import com.hurricache.grpc.BatchValueResponse;
import com.hurricache.grpc.BinaryPayload;
import com.hurricache.grpc.BoolResponse;
import com.hurricache.grpc.Key;
import com.hurricache.grpc.KeyBinaryPayload;
import com.hurricache.grpc.Value;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;

class StreamBatchMapObserverTest {

    private static Key key(byte[] bytes) {
        return Key.newBuilder()
                .setPayload(KeyBinaryPayload.newBuilder()
                        .setPayload(ByteString.copyFrom(bytes)).setSize(bytes.length))
                .build();
    }

    private static Value value(byte[] bytes) {
        return Value.newBuilder()
                .setValue(BinaryPayload.newBuilder()
                        .setPayload(ByteString.copyFrom(bytes)).setSize(bytes.length))
                .build();
    }

    @Test
    void pairsKeysWithValues() {
        CompletableFuture<Map<Payload, Payload>> future = new CompletableFuture<>();
        StreamBatchMapObserver observer = new StreamBatchMapObserver(future);
        observer.onNext(BatchValueResponse.newBuilder()
                .addKeyUnordered(key(new byte[]{1}))
                .addKeyUnordered(key(new byte[]{2}))
                .addValueUnordered(value(new byte[]{10}))
                .addValueUnordered(value(new byte[]{20}))
                .build());
        observer.onCompleted();

        Map<Payload, Payload> result = future.join();
        assertEquals(2, result.size());
        assertArrayEquals(new byte[]{10}, result.get(Payload.of(new byte[]{1})).getValue());
        assertArrayEquals(new byte[]{20}, result.get(Payload.of(new byte[]{2})).getValue());
    }

    @Test
    void mergesAcrossBatches() {
        CompletableFuture<Map<Payload, Payload>> future = new CompletableFuture<>();
        StreamBatchMapObserver observer = new StreamBatchMapObserver(future);
        observer.onNext(BatchValueResponse.newBuilder()
                .addKeyUnordered(key(new byte[]{1}))
                .addValueUnordered(value(new byte[]{10}))
                .build());
        observer.onNext(BatchValueResponse.newBuilder()
                .addKeyUnordered(key(new byte[]{2}))
                .addValueUnordered(value(new byte[]{20}))
                .build());
        observer.onCompleted();
        assertEquals(2, future.join().size());
    }

    @Test
    void unpairedEntriesAreDropped() {
        CompletableFuture<Map<Payload, Payload>> future = new CompletableFuture<>();
        StreamBatchMapObserver observer = new StreamBatchMapObserver(future);
        observer.onNext(BatchValueResponse.newBuilder()
                .addKeyUnordered(key(new byte[]{1}))
                .addKeyUnordered(key(new byte[]{2}))
                .addValueUnordered(value(new byte[]{10}))
                .build());
        observer.onCompleted();
        Map<Payload, Payload> result = future.join();
        assertEquals(1, result.size());
        assertArrayEquals(new byte[]{10}, result.get(Payload.of(new byte[]{1})).getValue());
    }

    @Test
    void emptyStreamCompletesWithEmptyMap() {
        CompletableFuture<Map<Payload, Payload>> future = new CompletableFuture<>();
        new StreamBatchMapObserver(future).onCompleted();
        assertTrue(future.join().isEmpty());
    }

    @Test
    void booleanObserverAccumulates() {
        CompletableFuture<List<Boolean>> future = new CompletableFuture<>();
        StreamBatchMapObserver.BooleanObserver observer =
                new StreamBatchMapObserver.BooleanObserver(future);
        observer.onNext(BoolResponse.newBuilder().setValue(true).build());
        observer.onCompleted();
        assertEquals(List.of(true), future.join());
    }
}
