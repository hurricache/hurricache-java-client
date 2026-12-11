package com.hurricache.utils;

import com.google.protobuf.ByteString;
import com.hurricache.client.intf.Variant;
import com.hurricache.grpc.BatchValueResponse;
import com.hurricache.grpc.BinaryPayload;
import com.hurricache.grpc.BoolResponse;
import com.hurricache.grpc.Value;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.zip.GZIPOutputStream;

import static org.junit.jupiter.api.Assertions.*;

class StreamBatchUnorderedObserverTest {

    private static Value bytesValue(byte[] v) {
        return Value.newBuilder()
                .setValue(BinaryPayload.newBuilder().setPayload(ByteString.copyFrom(v)).setSize(v.length))
                .build();
    }

    @Test
    void accumulatesValuesAcrossBatches() {
        CompletableFuture<List<Variant>> future = new CompletableFuture<>();
        StreamBatchUnorderedObserver observer = new StreamBatchUnorderedObserver(future);
        observer.onNext(BatchValueResponse.newBuilder()
                .addValueUnordered(bytesValue(new byte[]{1}))
                .addValueUnordered(bytesValue(new byte[]{2}))
                .build());
        observer.onNext(BatchValueResponse.newBuilder()
                .addValueUnordered(bytesValue(new byte[]{3}))
                .build());
        observer.onCompleted();

        List<Variant> result = future.join();
        assertEquals(3, result.size());
        assertArrayEquals(new byte[]{1}, result.get(0).bytesValue());
        assertArrayEquals(new byte[]{2}, result.get(1).bytesValue());
        assertArrayEquals(new byte[]{3}, result.get(2).bytesValue());
    }

    @Test
    void decompressesCompressedValues() throws IOException {
        byte[] raw = new byte[2048];
        for (int i = 0; i < raw.length; i++) raw[i] = (byte) (i % 5);
        ByteArrayOutputStream baos = new ByteArrayOutputStream();
        try (GZIPOutputStream gz = new GZIPOutputStream(baos)) {
            gz.write(raw);
        }
        Value compressed = bytesValue(baos.toByteArray()).toBuilder()
                .setCompressionInfo(com.hurricache.grpc.CompressedInfo.newBuilder()
                        .setEnabled(true).setRawSize(raw.length))
                .build();

        CompletableFuture<List<Variant>> future = new CompletableFuture<>();
        StreamBatchUnorderedObserver observer = new StreamBatchUnorderedObserver(future);
        observer.onNext(BatchValueResponse.newBuilder().addValueUnordered(compressed).build());
        observer.onCompleted();
        assertArrayEquals(raw, future.join().get(0).bytesValue());
    }

    @Test
    void emptyStreamCompletesWithEmptyList() {
        CompletableFuture<List<Variant>> future = new CompletableFuture<>();
        new StreamBatchUnorderedObserver(future).onCompleted();
        assertTrue(future.join().isEmpty());
    }

    @Test
    void booleanObserverAccumulates() {
        CompletableFuture<List<Boolean>> future = new CompletableFuture<>();
        StreamBatchUnorderedObserver.BooleanObserver observer =
                new StreamBatchUnorderedObserver.BooleanObserver(future);
        observer.onNext(BoolResponse.newBuilder().setValue(true).build());
        observer.onNext(BoolResponse.newBuilder().setValue(false).build());
        observer.onCompleted();
        assertEquals(List.of(true, false), future.join());
    }
}
