package com.hurricache.client;

import com.google.protobuf.ByteString;
import com.hurricache.client.intf.KeyHintData;
import com.hurricache.client.intf.MoveEndpoint;
import com.hurricache.client.intf.MoveResult;
import com.hurricache.client.intf.OrderedPayload;
import com.hurricache.client.intf.OrderedVariant;
import com.hurricache.client.intf.Payload;
import com.hurricache.client.intf.Variant;
import com.hurricache.grpc.AddToRequest;
import com.hurricache.grpc.AddToValRequest;
import com.hurricache.grpc.AtomicCas;
import com.hurricache.grpc.AtomicCasRes;
import com.hurricache.grpc.BatchValueResponse;
import com.hurricache.grpc.BinaryPayload;
import com.hurricache.grpc.BoolResponse;
import com.hurricache.grpc.ContainerGetRequest;
import com.hurricache.grpc.ContainerType;
import com.hurricache.grpc.CreateContainerRequest;
import com.hurricache.grpc.CreateRequest;
import com.hurricache.grpc.GetRequest;
import com.hurricache.grpc.HurriCacheGrpcServiceGrpc;
import com.hurricache.grpc.IntResponse;
import com.hurricache.grpc.Key;
import com.hurricache.grpc.KeyBinaryPayload;
import com.hurricache.grpc.KeyHint;
import com.hurricache.grpc.KeyHintResponse;
import com.hurricache.grpc.KeyPositionRequest;
import com.hurricache.grpc.LockRequest;
import com.hurricache.grpc.LockResponse;
import com.hurricache.grpc.LockStatus;
import com.hurricache.grpc.LockType;
import com.hurricache.grpc.ExchangeRequest;
import com.hurricache.grpc.OrderedKey;
import com.hurricache.grpc.OrderedValue;
import com.hurricache.grpc.RemoveFromContainerRequest;
import com.hurricache.grpc.TtlRequest;
import com.hurricache.grpc.TtlResponse;
import com.hurricache.grpc.UnLockRequest;
import com.hurricache.grpc.UnlockResponse;
import com.hurricache.grpc.UpdateContainerRequest;
import com.hurricache.grpc.UpdateRequest;
import com.hurricache.grpc.UpdateValueResponse;
import com.hurricache.grpc.Value;
import com.hurricache.grpc.ValueResponse;
import com.hurricache.grpc.ValueType;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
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
import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;

import static org.junit.jupiter.api.Assertions.*;

/**
 * FastCacheAsyncSimpleClient against a fake in-process gRPC server:
 * verifies that each client method invokes the correct RPC with the
 * correctly built request and maps the response back.
 */
class FastCacheAsyncSimpleClientGrpcTest {

    private static final byte[] KEY = "test-key".getBytes(StandardCharsets.UTF_8);
    private static final Duration TIMEOUT = Duration.ofSeconds(10);

    private static Server server;
    private static FakeHurriCacheService fake;
    private FastCacheAsyncSimpleClient client;

    @BeforeAll
    static void startServer() throws IOException {
        fake = new FakeHurriCacheService();
        server = ServerBuilder.forPort(0).addService(fake).build().start();
    }

    @AfterAll
    static void stopServer() {
        server.shutdownNow();
    }

    @BeforeEach
    void setUp() {
        fake.requests.clear();
        fake.failAll = false;
        client = new FastCacheAsyncSimpleClient(
                NettyChannelBuilder.forAddress("127.0.0.1", server.getPort()).usePlaintext().build(),
                0, TIMEOUT);
    }

    @AfterEach
    void tearDown() {
        client.shutdown();
    }

    // ---------------------------------------------------------------- scalars

    @Test
    void createHitsCreateKeyValue() {
        KeyHintData hint = client.create(KEY, null, Variant.ofLong(5), Duration.ofSeconds(30), 7, TIMEOUT).join();
        assertEquals(11, hint.getStrong_hash());
        assertEquals(22, hint.getWeek_hash());
        assertFalse(hint.isWasRelayed());

        CreateRequest req = fake.request("createKeyValue");
        assertArrayEquals(KEY, req.getKey().getPayload().getPayload().toByteArray());
        assertEquals(7, req.getKey().getClientId());
        assertEquals(ValueType.INT, req.getValue().getValueType());
        assertEquals(5L, req.getValue().getValue().getIntPayload());
        assertTrue(req.getValue().hasTtl());
    }

    @Test
    void getHitsGetValue() {
        Variant v = client.get(KEY, null, 7, TIMEOUT).join();
        assertTrue(v.isInt());
        assertEquals(55L, v.longValue());
        GetRequest req = fake.request("getValue");
        assertArrayEquals(KEY, req.getKey().getPayload().getPayload().toByteArray());
    }

    @Test
    void popHitsGetAndDeleteValue() {
        assertEquals(77L, client.pop(KEY, null, 7, TIMEOUT).join().longValue());
        assertNotNull(fake.request("getAndDeleteValue"));
    }

    @Test
    void replaceHitsUpdateValue() {
        Variant previous = client.replace(KEY, null, Variant.ofLong(9), null, 7, TIMEOUT).join();
        assertEquals(42L, previous.longValue());
        UpdateRequest req = fake.request("updateValue");
        assertArrayEquals(KEY, req.getKey().getPayload().getPayload().toByteArray());
        assertEquals(9L, req.getValue().getValue().getIntPayload());
    }

    @Test
    void containsKeyHitsExistKey() {
        assertTrue(client.containsKey(KEY, null, 7, TIMEOUT).join());
        assertNotNull(fake.request("existKey"));
    }

    @Test
    void removeHitsRemove() {
        assertTrue(client.remove(KEY, null, 7, TIMEOUT).join());
        assertNotNull(fake.request("remove"));
    }

    @Test
    void moveHitsMoveDataAndDecodesValue() {
        MoveResult result = client.move(MoveEndpoint.at("queue", 0), MoveEndpoint.scalar("current"), true).join();
        assertTrue(result.isSuccess());
        assertEquals(42L, result.getValue().longValue());
        assertEquals(11, result.getHint().getWeek_hash());
        assertEquals(22, result.getHint().getStrong_hash());
        ExchangeRequest request = fake.request("moveData");
        assertEquals(0, request.getSrcIndex());
        assertEquals("current", request.getDstKey().getPayload().getPayload().toString(StandardCharsets.UTF_8));
        assertTrue(request.getReturnValue());
        assertFalse(request.getAllowCrossPartition());
    }

    @Test
    void swapHitsSwapData() {
        MoveResult result = client.swap(MoveEndpoint.at("left", 0), MoveEndpoint.at("right", 1)).join();
        assertTrue(result.isSuccess());
        ExchangeRequest request = fake.request("swapData");
        assertEquals(0, request.getSrcIndex());
        assertEquals(1, request.getDstIndex());
        assertFalse(request.getAllowCrossPartition());
        assertFalse(request.getReturnValue());
    }

    @Test
    void setTtlHitsSetTtl() {
        long before = System.currentTimeMillis();
        assertTrue(client.setTtl(KEY, null, 60_000, 7, TIMEOUT).join());
        long after = System.currentTimeMillis();
        TtlRequest req = fake.request("setTtl");
        // client converts relative ttl to an absolute expiry timestamp
        assertTrue(req.getTtl() >= before + 60_000 && req.getTtl() <= after + 60_000,
                "ttl=" + req.getTtl());
        assertArrayEquals(KEY, req.getKey().getPayload().getPayload().toByteArray());
    }

    @Test
    void getTtlHitsGetTtl() {
        long remaining = client.getTtl(KEY, null, 7, TIMEOUT).join();
        assertTrue(remaining > 0 && remaining <= 4321, "remaining=" + remaining);
        assertNotNull(fake.request("getTtl"));
    }

    @Test
    void serverErrorPropagates() {
        fake.failAll = true;
        CompletionException e = assertThrows(CompletionException.class,
                () -> client.get(KEY, null, 7, TIMEOUT).join());
        assertInstanceOf(StatusRuntimeException.class, e.getCause());
    }

    // ------------------------------------------------------------------ locks

    @Test
    void lockHitsLockObject() {
        long beforeSec = System.currentTimeMillis() / 1000;
        assertEquals(LockStatus.OK,
                client.lock(KEY, null, LockType.WRITE_LOCK, 7, Duration.ofSeconds(15), TIMEOUT).join());
        long afterSec = System.currentTimeMillis() / 1000;
        LockRequest req = fake.request("lockObject");
        assertEquals(LockType.WRITE_LOCK, req.getLockType());
        // lock duration is sent as an absolute expiry in epoch seconds
        assertTrue(req.getLockDuration() >= beforeSec + 15 && req.getLockDuration() <= afterSec + 15,
                "lockDuration=" + req.getLockDuration());
        assertEquals(7, req.getClientId());
    }

    @Test
    void unlockHitsUnlockObject() {
        assertEquals(LockStatus.OK, client.unlock(KEY, null, 7, TIMEOUT).join());
        UnLockRequest req = fake.request("unlockObject");
        assertEquals(7, req.getClientId());
        assertArrayEquals(KEY, req.getKey().getPayload().getPayload().toByteArray());
    }

    // ---------------------------------------------------------------- atomics

    @Test
    void addLongHitsAtomicAdd() {
        Number result = client.add(KEY, null, 3L, null, 7, TIMEOUT).join();
        assertEquals(105L, result.longValue());
        assertInstanceOf(Long.class, result);
        CreateRequest req = fake.request("atomicAdd");
        assertEquals(ValueType.INT, req.getValue().getValueType());
        assertEquals(3L, req.getValue().getValue().getIntPayload());
    }

    @Test
    void addDoubleHitsAtomicAdd() {
        Number result = client.add(KEY, null, 1.5, null, 7, TIMEOUT).join();
        assertEquals(105.0, result.doubleValue());
        CreateRequest req = fake.request("atomicAdd");
        assertEquals(ValueType.DOUBLE, req.getValue().getValueType());
        assertEquals(1.5, req.getValue().getValue().getDoublePayload());
    }

    @Test
    void subHitsAtomicSub() {
        assertEquals(95L, client.sub(KEY, null, 3L, null, 7, TIMEOUT).join().longValue());
        assertEquals(95L, client.sub(KEY, null, 0.5, null, 7, TIMEOUT).join().longValue());
        CreateRequest req = fake.request("atomicSub");
        assertEquals(ValueType.DOUBLE, req.getValue().getValueType());
    }

    @Test
    void exchangeHitsAtomicExchange() {
        assertEquals(1L, client.exchange(KEY, null, 10L, null, 7, TIMEOUT).join().longValue());
        CreateRequest req = fake.request("atomicExchange");
        assertEquals(10L, req.getValue().getValue().getIntPayload());
    }

    @Test
    void bitwiseOpsHitRespectiveRpcs() {
        assertEquals(6L, client.and(KEY, null, 0xF0L, null, 7, TIMEOUT).join());
        assertEquals(0xF0L, ((CreateRequest) fake.request("atomicAnd")).getValue().getValue().getIntPayload());

        assertEquals(7L, client.or(KEY, null, 0x0FL, null, 7, TIMEOUT).join());
        assertEquals(0x0FL, ((CreateRequest) fake.request("atomicOr")).getValue().getValue().getIntPayload());

        assertEquals(5L, client.xor(KEY, null, 0xFFL, null, 7, TIMEOUT).join());
        assertEquals(0xFFL, ((CreateRequest) fake.request("atomicXor")).getValue().getValue().getIntPayload());
    }

    @Test
    void compareAndSetHitsAtomicCas() {
        AtomicCasRes res = client.compareAndSet(KEY, null, 5L, 6L, null, 7, TIMEOUT).join();
        assertTrue(res.getResult());
        AtomicCas req = fake.request("atomicCompareAndSet");
        assertEquals(5L, req.getExpected().getValue().getIntPayload());
        assertEquals(6L, req.getToSet().getValue().getIntPayload());
        assertArrayEquals(KEY, req.getKey().getPayload().getPayload().toByteArray());
    }

    @Test
    void compareAndSetDouble() {
        assertTrue(client.compareAndSet(KEY, null, 1.5, 2.5, null, 7, TIMEOUT).join().getResult());
        AtomicCas req = fake.request("atomicCompareAndSet");
        assertEquals(1.5, req.getExpected().getValue().getDoublePayload());
        assertEquals(2.5, req.getToSet().getValue().getDoublePayload());
    }

    @Test
    void compareAndSetInContainerUsesElementKey() {
        byte[] elementKey = "element".getBytes();
        assertTrue(client.compareAndSetInContainer(KEY, null, elementKey, 1L, 2L, 7, TIMEOUT).join().getResult());
        AtomicCas req = fake.request("atomicCompareAndSet");
        assertArrayEquals(elementKey, req.getElementKey().getPayload().getPayload().toByteArray());
    }

    // -------------------------------------------------------------- containers

    @Test
    void createVectorHitsCreateContainer() {
        KeyHintData hint = client.createVector(KEY, null, List.of(Variant.ofLong(1), Variant.ofLong(2)),
                null, 7, TIMEOUT).join();
        assertEquals(33, hint.getStrong_hash());
        CreateContainerRequest req = fake.request("createContainer");
        assertEquals(ContainerType.VECTOR, req.getType());
        assertEquals(2, req.getValueUnorderedCount());
        assertEquals(1L, req.getValueUnordered(0).getValue().getIntPayload());
    }

    @Test
    void createQueueAndListAndSet() {
        client.createQueue(KEY, null, List.of(Variant.ofLong(1)), null, 7, TIMEOUT).join();
        assertEquals(ContainerType.QUEUE, ((CreateContainerRequest) fake.request("createContainer")).getType());

        client.createList(KEY, null, List.of(Variant.ofLong(1)), null, 7, TIMEOUT).join();
        assertEquals(ContainerType.LIST, ((CreateContainerRequest) fake.request("createContainer")).getType());

        client.createSet(KEY, null, List.of(Variant.ofLong(1)), null, 7, TIMEOUT).join();
        assertEquals(ContainerType.SET, ((CreateContainerRequest) fake.request("createContainer")).getType());
    }

    @Test
    void createMapSendsKeyValuePairs() {
        client.createMap(KEY, null, Map.of(Payload.of(new byte[]{1}), Variant.ofLong(10)), null, 7, TIMEOUT).join();
        CreateContainerRequest req = fake.request("createContainer");
        assertEquals(ContainerType.MAP, req.getType());
        assertEquals(1, req.getKeyUnorderedCount());
        assertArrayEquals(new byte[]{1}, req.getKeyUnordered(0).getPayload().getPayload().toByteArray());
        assertEquals(10L, req.getValueUnordered(0).getValue().getIntPayload());
    }

    @Test
    void createOrderedSetSendsWeightedValues() {
        client.createOrderedSet(KEY, null, List.of(OrderedVariant.of(Variant.ofLong(5), 100L)), null, 7, TIMEOUT).join();
        CreateContainerRequest req = fake.request("createContainer");
        assertEquals(ContainerType.ORDERED_SET, req.getType());
        assertEquals(1, req.getValueOrderedCount());
        assertEquals(100L, req.getValueOrdered(0).getOrder());
        assertEquals(5L, req.getValueOrdered(0).getValue().getIntPayload());
    }

    @Test
    void createOrderedMapSendsOrderedKeys() {
        client.createOrderedMap(KEY, null,
                Map.of(OrderedPayload.of(9L, new byte[]{3}), Variant.ofLong(11)), null, 7, TIMEOUT).join();
        CreateContainerRequest req = fake.request("createContainer");
        assertEquals(ContainerType.ORDERED_MAP, req.getType());
        assertEquals(1, req.getKeyOrderedCount());
        assertEquals(9L, req.getKeyOrdered(0).getOrder());
        assertArrayEquals(new byte[]{3}, req.getKeyOrdered(0).getPayload().getPayload().toByteArray());
    }

    @Test
    void getSizeHitsGetSize() {
        assertEquals(3, client.getSize(KEY, null, 7, TIMEOUT).join());
        assertNotNull(fake.request("getSize"));
    }

    @Test
    void getListStreamsUnorderedValues() {
        List<Variant> result = client.getList(KEY, null, 7, TIMEOUT).join();
        assertEquals(1, result.size());
        assertEquals(10L, result.get(0).longValue());
        assertNotNull(fake.request("getContainer"));
    }

    @Test
    void getMapPairsKeysAndValues() {
        Map<Payload, Variant> result = client.getMap(KEY, null, 7, TIMEOUT).join();
        assertEquals(1, result.size());
        assertEquals(10L, result.get(Payload.of(new byte[]{101})).longValue());
    }

    @Test
    void getOrderedSetStreamsWeightedValues() {
        List<OrderedVariant> result = client.getOrderedSet(KEY, null, 7, TIMEOUT).join();
        assertEquals(1, result.size());
        assertEquals(7L, result.get(0).variant().longValue());
        assertEquals(5L, result.get(0).getOrder());
    }

    @Test
    void getOrderedMapPairsOrderedKeys() {
        Map<OrderedPayload, Variant> result = client.getOrderedMap(KEY, null, 7, TIMEOUT).join();
        assertEquals(1, result.size());
        assertEquals(10L, result.get(OrderedPayload.of(new byte[]{102}, 3L)).longValue());
    }

    // ------------------------------------------------------------ element ops

    @Test
    void getRangeHitsGetElementsInRange() {
        List<Variant> result = client.getRange(KEY, null, ContainerType.LIST, 2, 5, 7, TIMEOUT).join();
        assertEquals(2, result.size());
        assertArrayEquals(new byte[]{1}, result.get(0).bytesValue());
        assertArrayEquals(new byte[]{2}, result.get(1).bytesValue());
        KeyPositionRequest req = fake.request("getElementsInRange");
        assertEquals(2, req.getPos());
        assertEquals(5, req.getEnd());
        assertEquals(ContainerType.LIST, req.getType());
    }

    @Test
    void getRangeRejectsUnsupportedType() {
        assertThrows(IllegalArgumentException.class,
                () -> client.getRange(KEY, null, ContainerType.MAP, 0, 1, 7, TIMEOUT));
    }

    @Test
    void peekAndPopEnds() {
        assertEquals(21L, client.peekHead(KEY, null, 7, TIMEOUT).join().longValue());
        assertNotNull(fake.request("getHead"));
        assertEquals(22L, client.peekTail(KEY, null, 7, TIMEOUT).join().longValue());
        assertNotNull(fake.request("getTail"));
        assertEquals(23L, client.popHead(KEY, null, 7, TIMEOUT).join().longValue());
        assertNotNull(fake.request("getAndDeleteHead"));
        assertEquals(24L, client.popTail(KEY, null, 7, TIMEOUT).join().longValue());
        assertNotNull(fake.request("getAndDeleteTail"));
    }

    @Test
    void getAtHitsGetElementAtPosition() {
        assertEquals(25L, client.getAt(KEY, null, 3, 7, TIMEOUT).join().longValue());
        KeyPositionRequest req = fake.request("getElementAtPosition");
        assertEquals(3, req.getPos());
    }

    @Test
    void popAtHitsGetAndDeleteElementAtPosition() {
        assertEquals(26L, client.popAt(KEY, null, 4, 7, TIMEOUT).join().longValue());
        KeyPositionRequest req = fake.request("getAndDeleteElementAtPosition");
        assertEquals(4, req.getPos());
    }

    @Test
    void deleteEndsHitRespectiveRpcs() {
        assertEquals(1, client.deleteHead(KEY, null, 7, TIMEOUT).join());
        assertNotNull(fake.request("deleteHead"));
        assertEquals(2, client.deleteTail(KEY, null, 7, TIMEOUT).join());
        assertNotNull(fake.request("deleteTail"));
    }

    @Test
    void removeAtHitsDeleteElementAtPosition() {
        assertEquals(4, client.removeAt(KEY, null, 2, 5, 7, TIMEOUT).join());
        KeyPositionRequest req = fake.request("deleteElementAtPosition");
        assertEquals(2, req.getPos());
        assertEquals(5, req.getEnd());
    }

    @Test
    void pushOperationsHitRespectiveRpcs() {
        List<Variant> data = List.of(Variant.ofLong(1));
        assertEquals(6, client.pushTail(KEY, null, data, 7, TIMEOUT).join());
        assertNotNull(fake.request("addElementToTail"));
        assertEquals(7, client.pushHead(KEY, null, data, 7, TIMEOUT).join());
        assertNotNull(fake.request("addElementToHead"));
        assertEquals(5, client.addElementUnordered(KEY, null, data, 7, TIMEOUT).join());
        assertNotNull(fake.request("addElement"));
    }

    @Test
    void insertAtSendsPosition() {
        assertEquals(5, client.insertAt(KEY, null, List.of(Variant.ofLong(1)), 3, 7, TIMEOUT).join());
        AddToRequest req = fake.request("addElement");
        assertEquals(3, req.getPos());
        assertEquals(1, req.getValueUnorderedCount());
    }

    @Test
    void insertBeforeAfterHitPositionalRpc() {
        List<Variant> data = List.of(Variant.ofLong(1));
        assertEquals(8, client.insertBefore(KEY, null, data, Variant.ofLong(9), 7, TIMEOUT).join());
        assertTrue(((AddToValRequest) fake.request("addElementToPositionByValue")).getIsBefore());
        assertEquals(9L, ((AddToValRequest) fake.request("addElementToPositionByValue"))
                .getPos().getValue().getIntPayload());

        assertEquals(8, client.insertAfter(KEY, null, data, Variant.ofLong(9), 7, TIMEOUT).join());
        assertFalse(((AddToValRequest) fake.request("addElementToPositionByValue")).getIsBefore());
    }

    // ----------------------------------------------------------- in-container

    @Test
    void getInContainerHitsGetValueInContainerByKey() {
        byte[] elementKey = "element".getBytes();
        assertEquals(27L, client.getInContainer(KEY, null, elementKey, 7, TIMEOUT).join().longValue());
        ContainerGetRequest req = fake.request("getValueInContainerByKey");
        assertArrayEquals(KEY, req.getKey().getPayload().getPayload().toByteArray());
    }

    @Test
    void popInContainerHitsGetAndDeleteValueInContainer() {
        assertEquals(28L, client.popInContainer(KEY, null, "element".getBytes(), 7, TIMEOUT).join().longValue());
        assertNotNull(fake.request("getAndDeleteValueInContainer"));
    }

    @Test
    void containsInContainerHitsExistInContainerByKey() {
        assertTrue(client.containsKey(KEY, null, "element".getBytes(), 7, TIMEOUT).join());
        assertNotNull(fake.request("existInContainerByKey"));
    }

    @Test
    void updateInContainerHitsUpdateValueInContainer() {
        Variant previous = client.update(KEY, null, "element".getBytes(), Variant.ofLong(3), 7, TIMEOUT).join();
        assertEquals(43L, previous.longValue());
        assertNotNull(fake.request("updateValueInContainer"));
    }

    @Test
    void putAllSendsPairs() {
        assertEquals(5, client.putAll(KEY, null, List.of(Payload.of(new byte[]{1})),
                List.of(Variant.ofLong(10)), 7, TIMEOUT).join());
        AddToRequest req = fake.request("addElement");
        assertEquals(1, req.getKeyUnorderedCount());
        assertEquals(10L, req.getValueUnordered(0).getValue().getIntPayload());
    }

    @Test
    void addElementOrderedMapSendsOrderedKeys() {
        assertEquals(5, client.addElementOrderedMap(KEY, null, List.of(OrderedPayload.of(4L, new byte[]{8})),
                List.of(Variant.ofLong(12)), 7, TIMEOUT).join());
        AddToRequest req = fake.request("addElement");
        assertEquals(1, req.getKeyOrderedCount());
        assertEquals(4L, req.getKeyOrdered(0).getOrder());
    }

    @Test
    void addElementWithWeightSendsOrderedValues() {
        assertEquals(5, client.addElementWithWeight(KEY, null,
                List.of(OrderedVariant.of(Variant.ofLong(1), 50L)), 7, TIMEOUT).join());
        AddToRequest req = fake.request("addElement");
        assertEquals(1, req.getValueOrderedCount());
        assertEquals(50L, req.getValueOrdered(0).getOrder());
    }

    @Test
    void removeFromContainerByKeyHitsDeleteRpc() {
        assertEquals(1, client.removeFromContainerByKey(KEY, null, Payload.of(new byte[]{1}), 7, TIMEOUT).join());
        assertNotNull(fake.request("deleteFromContainerByKey"));
    }

    @Test
    void removeFromContainerByKeyAndValueHitsDeleteRpc() {
        assertEquals(2, client.removeFromContainerByKeyAndValue(KEY, null,
                List.of(Payload.of(new byte[]{1})), List.of(Variant.ofLong(1)), 7, TIMEOUT).join());
        assertNotNull(fake.request("deleteFromContainerByKeyValue"));
    }

    // ------------------------------------------------------ container atomics

    @Test
    void addInContainerByKeyHitsAtomicAdd() {
        byte[] elementKey = "element".getBytes();
        assertEquals(105L, client.addInContainer(KEY, null, elementKey, 3L, null, 7, TIMEOUT).join().longValue());
        CreateRequest req = fake.request("atomicAdd");
        assertEquals(3L, req.getValue().getValue().getIntPayload());
        assertArrayEquals(elementKey,
                req.getContainerKey().getContainerKey().getPayload().getPayload().toByteArray());
    }

    @Test
    void addInContainerByPosHitsAtomicAdd() {
        assertEquals(105L, client.addInContainer(KEY, null, 4L, 3L, null, 7, TIMEOUT).join().longValue());
        CreateRequest req = fake.request("atomicAdd");
        assertEquals(4L, req.getContainerKey().getPos());
    }

    @Test
    void exchangeInContainerByKey() {
        assertEquals(1L, client.exchangeInContainer(KEY, null, "element".getBytes(), 9L, null, 7, TIMEOUT)
                .join().longValue());
        assertNotNull(fake.request("atomicExchange"));
    }

    @Test
    void bitwiseInContainerByPos() {
        assertEquals(6L, client.andInContainer(KEY, null, 2L, 0xF0L, null, 7, TIMEOUT).join());
        assertEquals(2L, ((CreateRequest) fake.request("atomicAnd")).getContainerKey().getPos());
        assertEquals(7L, client.orInContainer(KEY, null, "element".getBytes(), 0x0FL, null, 7, TIMEOUT).join());
        assertEquals(5L, client.xorInContainer(KEY, null, 2L, 0xFFL, null, 7, TIMEOUT).join());
    }
}
