package com.hurricache.client;

import com.hurricache.client.intf.KeyHintData;
import com.hurricache.client.intf.Mode;
import com.hurricache.client.intf.Variant;
import com.hurricache.grpc.coordinator.CoordinatorServiceGrpc;
import com.hurricache.grpc.coordinator.Endpoint;
import com.hurricache.grpc.coordinator.NodeRole;
import com.hurricache.grpc.coordinator.PeerRouting;
import com.hurricache.grpc.coordinator.RoutingInfoData;
import com.hurricache.grpc.coordinator.Void;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;

/**
 * FastCacheAsyncSmartClient against a fake coordinator and two fake cache
 * nodes: verifies routing to master, mode override to backup, UNAVAILABLE
 * failover and FAILED_PRECONDITION rerouting.
 */
class FastCacheAsyncSmartClientTest {

    private static final byte[] KEY = "route-me".getBytes(StandardCharsets.UTF_8);
    private static final Duration TIMEOUT = Duration.ofSeconds(10);
    private static final int SHARDS = 4;

    private static FakeHurriCacheService masterService;
    private static FakeHurriCacheService backupService;
    private static Server masterServer;
    private static Server backupServer;
    private static Server coordinatorServer;

    private FastCacheAsyncSmartClient client;

    @BeforeAll
    static void startServers() throws IOException {
        masterService = new FakeHurriCacheService();
        backupService = new FakeHurriCacheService();
        masterServer = ServerBuilder.forPort(0).addService(masterService).build().start();
        backupServer = ServerBuilder.forPort(0).addService(backupService).build().start();
        coordinatorServer = ServerBuilder.forPort(0).addService(new FakeCoordinatorService(masterServer.getPort(), backupServer.getPort())).build().start();
    }

    @AfterAll
    static void stopServers() {
        masterServer.shutdownNow();
        backupServer.shutdownNow();
        coordinatorServer.shutdownNow();
    }

    @BeforeEach
    void setUp() {
        masterService.requests.clear();
        backupService.requests.clear();
        masterService.failAll = false;
        backupService.failAll = false;
        masterService.failUnavailable = false;
        backupService.failUnavailable = false;
        masterService.rerouteTo = null;
        backupService.rerouteTo = null;
        client = new FastCacheAsyncSmartClient(
                List.of("127.0.0.1:" + coordinatorServer.getPort()), 7, TIMEOUT);
    }

    @AfterEach
    void tearDown() {
        client.shutdown();
    }

    @Test
    void becomesReadyAndExposesCoordinatorTarget() {
        assertDoesNotThrow(() -> client.get(KEY, null, 7, TIMEOUT).join());
        assertTrue(client.getReadyFlag());
        assertEquals("127.0.0.1:" + coordinatorServer.getPort(), client.getTarget());
    }

    @Test
    void createRoutesToMasterNode() {
        KeyHintData hint = client.create(KEY, null, Variant.ofLong(1), null, 7, TIMEOUT).join();
        assertEquals(11, hint.getStrong_hash());
        assertNotNull(masterService.request("createKeyValue"));
        assertNull(backupService.request("createKeyValue"));
    }

    @Test
    void readRoutesToMasterNode() {
        assertEquals(55L, client.get(KEY, null, 7, TIMEOUT).join().longValue());
        assertNotNull(masterService.request("getValue"));
        assertNull(backupService.request("getValue"));
    }

    @Test
    void backupModeRoutesToBackupNode() {
        try {
            client.setMode(Mode.BACKUP);
            assertEquals(55L, client.get(KEY, null, 7, TIMEOUT).join().longValue());
            assertNotNull(backupService.request("getValue"));
            assertNull(masterService.request("getValue"));
        } finally {
            client.clearMode();
        }
    }

    @Test
    void masterModeKeepsTrafficOnMaster() {
        try {
            client.setMode(Mode.MASTER);
            assertEquals(55L, client.get(KEY, null, 7, TIMEOUT).join().longValue());
            assertNotNull(masterService.request("getValue"));
            assertNull(backupService.request("getValue"));
        } finally {
            client.clearMode();
        }
    }

    @Test
    void masterUnavailableFallsBackToBackup() {
        masterService.failUnavailable = true;
        assertEquals(55L, client.get(KEY, null, 7, TIMEOUT).join().longValue());
        assertNotNull(masterService.request("getValue"));
        assertNotNull(backupService.request("getValue"));
    }

    @Test
    void failedPreconditionReroutesToAdvertisedTarget() {
        masterService.rerouteTo = "127.0.0.1:" + backupServer.getPort();
        assertEquals(55L, client.get(KEY, null, 7, TIMEOUT).join().longValue());
        assertNotNull(masterService.request("getValue"));
        assertNotNull(backupService.request("getValue"));
    }

    @Test
    void bothNodesDownFails() {
        masterService.failUnavailable = true;
        backupService.failUnavailable = true;
        assertThrows(java.util.concurrent.CompletionException.class,
                () -> client.get(KEY, null, 7, TIMEOUT).join());
    }

    @Test
    void writeGoesThroughExecuteWrite() {
        assertTrue(client.remove(KEY, null, 7, TIMEOUT).join());
        assertNotNull(masterService.request("remove"));
        assertNull(backupService.request("remove"));
    }
}
