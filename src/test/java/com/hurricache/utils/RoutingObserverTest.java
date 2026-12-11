package com.hurricache.utils;

import com.hurricache.grpc.coordinator.PeerRouting;
import com.hurricache.grpc.coordinator.RoutingInfoData;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.concurrent.CompletableFuture;

import static org.junit.jupiter.api.Assertions.*;

class RoutingObserverTest {

    @Test
    void accumulatesPeersAndTracksMaxShards() {
        CompletableFuture<List<PeerRouting>> future = new CompletableFuture<>();
        RoutingObserver observer = new RoutingObserver(future);
        observer.onNext(RoutingInfoData.newBuilder()
                .setMaxShards(3)
                .addPeerRouting(PeerRouting.getDefaultInstance())
                .build());
        observer.onNext(RoutingInfoData.newBuilder()
                .setMaxShards(8)
                .addPeerRouting(PeerRouting.getDefaultInstance())
                .addPeerRouting(PeerRouting.getDefaultInstance())
                .build());
        observer.onNext(RoutingInfoData.newBuilder().setMaxShards(5).build());
        observer.onCompleted();

        assertEquals(3, future.join().size());
        assertEquals(8, observer.getMaxShards());
    }

    @Test
    void emptyStreamYieldsEmptyRouting() {
        CompletableFuture<List<PeerRouting>> future = new CompletableFuture<>();
        RoutingObserver observer = new RoutingObserver(future);
        observer.onCompleted();
        assertTrue(future.join().isEmpty());
        assertEquals(0, observer.getMaxShards());
    }
}
