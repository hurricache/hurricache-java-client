package com.hurricache.client;

import com.hurricache.grpc.coordinator.CoordinatorServiceGrpc;
import com.hurricache.grpc.coordinator.Endpoint;
import com.hurricache.grpc.coordinator.NodeRole;
import com.hurricache.grpc.coordinator.PeerRouting;
import com.hurricache.grpc.coordinator.RoutingInfoData;
import com.hurricache.grpc.coordinator.Void;
import io.grpc.stub.StreamObserver;

/** Fake coordinator serving a static two-node topology (master + backup over all shards). */
class FakeCoordinatorService extends CoordinatorServiceGrpc.CoordinatorServiceImplBase {

    private static final int SHARDS = 4;

    private final int masterPort;
    private final int backupPort;

    FakeCoordinatorService(int masterPort, int backupPort) {
        this.masterPort = masterPort;
        this.backupPort = backupPort;
    }

    private static PeerRouting peer(int port, NodeRole role) {
        PeerRouting.Builder builder = PeerRouting.newBuilder()
                .setTarget(Endpoint.newBuilder().setIp("127.0.0.1").setPort(port))
                .setRole(role);
        for (int i = 0; i < SHARDS; i++) {
            builder.addPartitionIds(i);
        }
        return builder.build();
    }

    @Override
    public void provideGlobalRoutingInfo(Void request, StreamObserver<RoutingInfoData> obs) {
        obs.onNext(RoutingInfoData.newBuilder()
                .setMaxShards(SHARDS)
                .addPeerRouting(peer(masterPort, NodeRole.MASTER))
                .addPeerRouting(peer(backupPort, NodeRole.BACKUP))
                .build());
        obs.onCompleted();
    }
}
