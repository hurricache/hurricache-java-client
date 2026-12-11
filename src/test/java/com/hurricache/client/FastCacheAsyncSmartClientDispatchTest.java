package com.hurricache.client;

import com.hurricache.client.intf.KeyHintData;
import com.hurricache.client.intf.OrderedPayload;
import com.hurricache.client.intf.OrderedVariant;
import com.hurricache.client.intf.Payload;
import com.hurricache.client.intf.Variant;
import com.hurricache.grpc.ContainerType;
import com.hurricache.grpc.LockType;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Smoke test: every HurriCacheClientInterface operation on the smart client
 * must dispatch through the routing machinery and reach the master node
 * without an exception.
 */
class FastCacheAsyncSmartClientDispatchTest {

    private static final byte[] BYTES = {1, 2};
    private static final KeyHintData HINT = KeyHintData.of(1, 2);
    private static final Variant VARIANT = Variant.ofLong(1);
    private static final Payload PAYLOAD = Payload.of(new byte[]{1});
    private static final OrderedPayload OPAYLOAD = OrderedPayload.of(1L, new byte[]{1});
    private static final List<Variant> VARIANTS = List.of(Variant.ofLong(1));
    private static final List<OrderedVariant> OVARIANTS = List.of(OrderedVariant.of(Variant.ofLong(1), 1L));
    private static final List<Payload> PAYLOADS = List.of(PAYLOAD);
    private static final List<OrderedPayload> OPAYLOADS = List.of(OPAYLOAD);
    private static final Map<Payload, Variant> MAP = Map.of(PAYLOAD, Variant.ofLong(1));
    private static final Map<OrderedPayload, Variant> OMAP = Map.of(OPAYLOAD, Variant.ofLong(1));
    private static final Duration DURATION = Duration.ofSeconds(5);

    private static FakeHurriCacheService masterService;
    private static FakeHurriCacheService backupService;
    private static Server masterServer;
    private static Server backupServer;
    private static Server coordinatorServer;

    private static FastCacheAsyncSmartClient client;

    @BeforeAll
    static void startServers() throws IOException {
        masterService = new FakeHurriCacheService();
        backupService = new FakeHurriCacheService();
        masterServer = ServerBuilder.forPort(0).addService(masterService).build().start();
        backupServer = ServerBuilder.forPort(0).addService(backupService).build().start();
        coordinatorServer = ServerBuilder.forPort(0)
                .addService(new FakeCoordinatorService(masterServer.getPort(), backupServer.getPort()))
                .build().start();
        client = new FastCacheAsyncSmartClient(
                List.of("127.0.0.1:" + coordinatorServer.getPort()), 7, Duration.ofSeconds(10));
    }

    @AfterAll
    static void stopServers() {
        client.shutdown();
        masterServer.shutdownNow();
        backupServer.shutdownNow();
        coordinatorServer.shutdownNow();
    }

    @Test
    void dispatch_setTtl() {
        assertDoesNotThrow(() -> client.setTtl(BYTES, HINT, 5L, 7, DURATION).join());
    }

    @Test
    void dispatch_getTtl() {
        assertDoesNotThrow(() -> client.getTtl(BYTES, HINT, 7, DURATION).join());
    }

    @Test
    void dispatch_pop() {
        assertDoesNotThrow(() -> client.pop(BYTES, HINT, 7, DURATION).join());
    }

    @Test
    void dispatch_create() {
        assertDoesNotThrow(() -> client.create(BYTES, HINT, VARIANT, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_get() {
        assertDoesNotThrow(() -> client.get(BYTES, HINT, 7, DURATION).join());
    }

    @Test
    void dispatch_replace() {
        assertDoesNotThrow(() -> client.replace(BYTES, HINT, VARIANT, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_containsKey() {
        assertDoesNotThrow(() -> client.containsKey(BYTES, HINT, 7, DURATION).join());
    }

    @Test
    void dispatch_remove() {
        assertDoesNotThrow(() -> client.remove(BYTES, HINT, 7, DURATION).join());
    }

    @Test
    void dispatch_createQueue() {
        assertDoesNotThrow(() -> client.createQueue(BYTES, HINT, VARIANTS, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_createList() {
        assertDoesNotThrow(() -> client.createList(BYTES, HINT, VARIANTS, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_createVector() {
        assertDoesNotThrow(() -> client.createVector(BYTES, HINT, VARIANTS, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_createSet() {
        assertDoesNotThrow(() -> client.createSet(BYTES, HINT, VARIANTS, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_createOrderedSet() {
        assertDoesNotThrow(() -> client.createOrderedSet(BYTES, HINT, OVARIANTS, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_createMap() {
        assertDoesNotThrow(() -> client.createMap(BYTES, HINT, MAP, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_createOrderedMap() {
        assertDoesNotThrow(() -> client.createOrderedMap(BYTES, HINT, OMAP, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_getSize() {
        assertDoesNotThrow(() -> client.getSize(BYTES, HINT, 7, DURATION).join());
    }

    @Test
    void dispatch_popHead() {
        assertDoesNotThrow(() -> client.popHead(BYTES, HINT, 7, DURATION).join());
    }

    @Test
    void dispatch_peekHead() {
        assertDoesNotThrow(() -> client.peekHead(BYTES, HINT, 7, DURATION).join());
    }

    @Test
    void dispatch_peekTail() {
        assertDoesNotThrow(() -> client.peekTail(BYTES, HINT, 7, DURATION).join());
    }

    @Test
    void dispatch_getAt() {
        assertDoesNotThrow(() -> client.getAt(BYTES, HINT, 7, 7, DURATION).join());
    }

    @Test
    void dispatch_getElementWithWeight() {
        assertDoesNotThrow(() -> client.getElementWithWeight(BYTES, HINT, 7, 7, DURATION).join());
    }

    @Test
    void dispatch_getAndRemoveElementWithWeight() {
        assertDoesNotThrow(() -> client.getAndRemoveElementWithWeight(BYTES, HINT, 7, 7, DURATION).join());
    }

    @Test
    void dispatch_getList() {
        assertDoesNotThrow(() -> client.getList(BYTES, HINT, 7, DURATION).join());
    }

    @Test
    void dispatch_getVector() {
        assertDoesNotThrow(() -> client.getVector(BYTES, HINT, 7, DURATION).join());
    }

    @Test
    void dispatch_getOrderedSet() {
        assertDoesNotThrow(() -> client.getOrderedSet(BYTES, HINT, 7, DURATION).join());
    }

    @Test
    void dispatch_getMap() {
        assertDoesNotThrow(() -> client.getMap(BYTES, HINT, 7, DURATION).join());
    }

    @Test
    void dispatch_getOrderedMap() {
        assertDoesNotThrow(() -> client.getOrderedMap(BYTES, HINT, 7, DURATION).join());
    }

    @Test
    void dispatch_getElementInRangeOrderedMap() {
        assertDoesNotThrow(() -> client.getElementInRangeOrderedMap(BYTES, HINT, 5L, 5L, true, 7, DURATION).join());
    }

    @Test
    void dispatch_getSet() {
        assertDoesNotThrow(() -> client.getSet(BYTES, HINT, 7, DURATION).join());
    }

    @Test
    void dispatch_getRange() {
        assertDoesNotThrow(() -> client.getRange(BYTES, HINT, ContainerType.VECTOR, 7, 7, 7, DURATION).join());
    }

    @Test
    void dispatch_getElementInRangeOrderedSet() {
        assertDoesNotThrow(() -> client.getElementInRangeOrderedSet(BYTES, HINT, 5L, 5L, true, 7, DURATION).join());
    }

    @Test
    void dispatch_getAndDeleteElementInRangeOrderedSet() {
        assertDoesNotThrow(() -> client.getAndDeleteElementInRangeOrderedSet(BYTES, HINT, 5L, 5L, true, 7, DURATION).join());
    }

    @Test
    void dispatch_getAndDeleteElementInRangeOrderedMap() {
        assertDoesNotThrow(() -> client.getAndDeleteElementInRangeOrderedMap(BYTES, HINT, 5L, 5L, true, 7, DURATION).join());
    }

    @Test
    void dispatch_getAndDeleteListElementsInRange() {
        assertDoesNotThrow(() -> client.getAndDeleteListElementsInRange(BYTES, HINT, 5L, 5L, true, 7, DURATION).join());
    }

    @Test
    void dispatch_getAndDeleteVectorElementsInRange() {
        assertDoesNotThrow(() -> client.getAndDeleteVectorElementsInRange(BYTES, HINT, 5L, 5L, true, 7, DURATION).join());
    }

    @Test
    void dispatch_getQueueElementsInRange() {
        assertDoesNotThrow(() -> client.getQueueElementsInRange(BYTES, HINT, 5L, 5L, true, 7, DURATION).join());
    }

    @Test
    void dispatch_getAndDeleteQueueElementsInRange() {
        assertDoesNotThrow(() -> client.getAndDeleteQueueElementsInRange(BYTES, HINT, 5L, 5L, true, 7, DURATION).join());
    }

    @Test
    void dispatch_addElementUnordered() {
        assertDoesNotThrow(() -> client.addElementUnordered(BYTES, HINT, VARIANTS, 7, DURATION).join());
    }

    @Test
    void dispatch_pushTail() {
        assertDoesNotThrow(() -> client.pushTail(BYTES, HINT, VARIANTS, 7, DURATION).join());
    }

    @Test
    void dispatch_pushHead() {
        assertDoesNotThrow(() -> client.pushHead(BYTES, HINT, VARIANTS, 7, DURATION).join());
    }

    @Test
    void dispatch_addElementWithWeight() {
        assertDoesNotThrow(() -> client.addElementWithWeight(BYTES, HINT, OVARIANTS, 7, DURATION).join());
    }

    @Test
    void dispatch_insertAt() {
        assertDoesNotThrow(() -> client.insertAt(BYTES, HINT, VARIANTS, 7, 7, DURATION).join());
    }

    @Test
    void dispatch_insertBefore() {
        assertDoesNotThrow(() -> client.insertBefore(BYTES, HINT, VARIANTS, VARIANT, 7, DURATION).join());
    }

    @Test
    void dispatch_insertAfter() {
        assertDoesNotThrow(() -> client.insertAfter(BYTES, HINT, VARIANTS, VARIANT, 7, DURATION).join());
    }

    @Test
    void dispatch_popTail() {
        assertDoesNotThrow(() -> client.popTail(BYTES, HINT, 7, DURATION).join());
    }

    @Test
    void dispatch_popAt() {
        assertDoesNotThrow(() -> client.popAt(BYTES, HINT, 7, 7, DURATION).join());
    }

    @Test
    void dispatch_deleteTail() {
        assertDoesNotThrow(() -> client.deleteTail(BYTES, HINT, 7, DURATION).join());
    }

    @Test
    void dispatch_deleteHead() {
        assertDoesNotThrow(() -> client.deleteHead(BYTES, HINT, 7, DURATION).join());
    }

    @Test
    void dispatch_removeAt() {
        assertDoesNotThrow(() -> client.removeAt(BYTES, HINT, 5L, 5L, 7, DURATION).join());
    }

    @Test
    void dispatch_removeFromContainerByKeyAndValue() {
        assertDoesNotThrow(() -> client.removeFromContainerByKeyAndValue(BYTES, HINT, PAYLOADS, VARIANTS, 7, DURATION).join());
    }

    @Test
    void dispatch_removeFromContainerByKey() {
        assertDoesNotThrow(() -> client.removeFromContainerByKey(BYTES, HINT, PAYLOAD, 7, DURATION).join());
    }

    @Test
    void dispatch_removeFromContainerByKey_2() {
        assertDoesNotThrow(() -> client.removeFromContainerByKey(BYTES, HINT, VARIANT, 7, DURATION).join());
    }

    @Test
    void dispatch_lock() {
        assertDoesNotThrow(() -> client.lock(BYTES, HINT, LockType.WRITE_LOCK, 7, DURATION, DURATION).join());
    }

    @Test
    void dispatch_unlock() {
        assertDoesNotThrow(() -> client.unlock(BYTES, HINT, 7, DURATION).join());
    }

    @Test
    void dispatch_exchange() {
        assertDoesNotThrow(() -> client.exchange(BYTES, HINT, 5L, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_exchange_2() {
        assertDoesNotThrow(() -> client.exchange(BYTES, HINT, 5.0, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_add() {
        assertDoesNotThrow(() -> client.add(BYTES, HINT, 5L, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_add_2() {
        assertDoesNotThrow(() -> client.add(BYTES, HINT, 5.0, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_sub() {
        assertDoesNotThrow(() -> client.sub(BYTES, HINT, 5L, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_sub_2() {
        assertDoesNotThrow(() -> client.sub(BYTES, HINT, 5.0, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_and() {
        assertDoesNotThrow(() -> client.and(BYTES, HINT, 5L, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_or() {
        assertDoesNotThrow(() -> client.or(BYTES, HINT, 5L, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_xor() {
        assertDoesNotThrow(() -> client.xor(BYTES, HINT, 5L, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_compareAndSet() {
        assertDoesNotThrow(() -> client.compareAndSet(BYTES, HINT, 5L, 5L, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_compareAndSet_2() {
        assertDoesNotThrow(() -> client.compareAndSet(BYTES, HINT, 5.0, 5.0, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_compareAndSetInContainer() {
        assertDoesNotThrow(() -> client.compareAndSetInContainer(BYTES, HINT, BYTES, 5L, 5L, 7, DURATION).join());
    }

    @Test
    void dispatch_compareAndSetInContainer_2() {
        assertDoesNotThrow(() -> client.compareAndSetInContainer(BYTES, HINT, BYTES, 5.0, 5.0, 7, DURATION).join());
    }

    @Test
    void dispatch_compareAndSetInContainer_3() {
        assertDoesNotThrow(() -> client.compareAndSetInContainer(BYTES, HINT, OPAYLOAD, 5L, 5L, 7, DURATION).join());
    }

    @Test
    void dispatch_compareAndSetInContainer_4() {
        assertDoesNotThrow(() -> client.compareAndSetInContainer(BYTES, HINT, OPAYLOAD, 5.0, 5.0, 7, DURATION).join());
    }

    @Test
    void dispatch_exchangeInContainer() {
        assertDoesNotThrow(() -> client.exchangeInContainer(BYTES, HINT, BYTES, 5L, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_exchangeInContainer_2() {
        assertDoesNotThrow(() -> client.exchangeInContainer(BYTES, HINT, BYTES, 5.0, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_exchangeInContainer_3() {
        assertDoesNotThrow(() -> client.exchangeInContainer(BYTES, HINT, 5L, 5L, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_exchangeInContainer_4() {
        assertDoesNotThrow(() -> client.exchangeInContainer(BYTES, HINT, 5L, 5.0, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_addInContainer() {
        assertDoesNotThrow(() -> client.addInContainer(BYTES, HINT, BYTES, 5L, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_addInContainer_2() {
        assertDoesNotThrow(() -> client.addInContainer(BYTES, HINT, BYTES, 5.0, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_addInContainer_3() {
        assertDoesNotThrow(() -> client.addInContainer(BYTES, HINT, 5L, 5L, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_addInContainer_4() {
        assertDoesNotThrow(() -> client.addInContainer(BYTES, HINT, 5L, 5.0, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_subInContainer() {
        assertDoesNotThrow(() -> client.subInContainer(BYTES, HINT, BYTES, 5L, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_subInContainer_2() {
        assertDoesNotThrow(() -> client.subInContainer(BYTES, HINT, BYTES, 5.0, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_subInContainer_3() {
        assertDoesNotThrow(() -> client.subInContainer(BYTES, HINT, 5L, 5L, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_subInContainer_4() {
        assertDoesNotThrow(() -> client.subInContainer(BYTES, HINT, 5L, 5.0, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_andInContainer() {
        assertDoesNotThrow(() -> client.andInContainer(BYTES, HINT, BYTES, 5L, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_andInContainer_2() {
        assertDoesNotThrow(() -> client.andInContainer(BYTES, HINT, 5L, 5L, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_orInContainer() {
        assertDoesNotThrow(() -> client.orInContainer(BYTES, HINT, BYTES, 5L, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_orInContainer_2() {
        assertDoesNotThrow(() -> client.orInContainer(BYTES, HINT, 5L, 5L, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_xorInContainer() {
        assertDoesNotThrow(() -> client.xorInContainer(BYTES, HINT, BYTES, 5L, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_xorInContainer_2() {
        assertDoesNotThrow(() -> client.xorInContainer(BYTES, HINT, 5L, 5L, DURATION, 7, DURATION).join());
    }

    @Test
    void dispatch_getInContainer() {
        assertDoesNotThrow(() -> client.getInContainer(BYTES, HINT, BYTES, 7, DURATION).join());
    }

    @Test
    void dispatch_popInContainer() {
        assertDoesNotThrow(() -> client.popInContainer(BYTES, HINT, BYTES, 7, DURATION).join());
    }

    @Test
    void dispatch_containsKey_2() {
        assertDoesNotThrow(() -> client.containsKey(BYTES, HINT, BYTES, 7, DURATION).join());
    }

    @Test
    void dispatch_update() {
        assertDoesNotThrow(() -> client.update(BYTES, HINT, BYTES, VARIANT, 7, DURATION).join());
    }

    @Test
    void dispatch_update_2() {
        assertDoesNotThrow(() -> client.update(BYTES, HINT, OPAYLOAD, 5L, 7, DURATION).join());
    }

    @Test
    void dispatch_incrementOrder() {
        assertDoesNotThrow(() -> client.incrementOrder(BYTES, HINT, OPAYLOAD, 5L, 7, DURATION).join());
    }

    @Test
    void dispatch_remove_2() {
        assertDoesNotThrow(() -> client.remove(BYTES, HINT, BYTES, 7, DURATION).join());
    }

    @Test
    void dispatch_putAll() {
        assertDoesNotThrow(() -> client.putAll(BYTES, HINT, PAYLOADS, VARIANTS, 7, DURATION).join());
    }

    @Test
    void dispatch_addElementOrderedMap() {
        assertDoesNotThrow(() -> client.addElementOrderedMap(BYTES, HINT, OPAYLOADS, VARIANTS, 7, DURATION).join());
    }
}
