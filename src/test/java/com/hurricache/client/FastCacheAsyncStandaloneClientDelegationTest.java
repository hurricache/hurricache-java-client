package com.hurricache.client;

import com.hurricache.client.intf.KeyHintData;
import com.hurricache.client.intf.OrderedPayload;
import com.hurricache.client.intf.OrderedVariant;
import com.hurricache.client.intf.Payload;
import com.hurricache.client.intf.Variant;
import com.hurricache.grpc.ContainerType;
import com.hurricache.grpc.LockType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

/**
 * Verifies that every FastCacheAsyncStandaloneClient method forwards
 * to the underlying FastCacheAsyncSimpleClient with unchanged arguments.
 */
class FastCacheAsyncStandaloneClientDelegationTest {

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

    private FastCacheAsyncSimpleClient delegate;
    private FastCacheAsyncStandaloneClient wrapper;

    @BeforeEach
    void setUp() {
        delegate = mock(FastCacheAsyncSimpleClient.class);
        wrapper = new FastCacheAsyncStandaloneClient(delegate);
    }

    @Test
    void delegates_getTarget() {
        wrapper.getTarget();
        verify(delegate).getTarget();
    }

    @Test
    void delegates_getDefaultClientId() {
        wrapper.getDefaultClientId();
        verify(delegate).getDefaultClientId();
    }

    @Test
    void delegates_getDefaultTimeout() {
        wrapper.getDefaultTimeout();
        verify(delegate).getDefaultTimeout();
    }

    @Test
    void delegates_shutdown() {
        wrapper.shutdown();
        verify(delegate).shutdown();
    }

    @Test
    void delegates_setTtl() {
        wrapper.setTtl(BYTES, HINT, 5L, 7, DURATION);
        verify(delegate).setTtl(BYTES, HINT, 5L, 7, DURATION);
    }

    @Test
    void delegates_getTtl() {
        wrapper.getTtl(BYTES, HINT, 7, DURATION);
        verify(delegate).getTtl(BYTES, HINT, 7, DURATION);
    }

    @Test
    void delegates_pop() {
        wrapper.pop(BYTES, HINT, 7, DURATION);
        verify(delegate).pop(BYTES, HINT, 7, DURATION);
    }

    @Test
    void delegates_create() {
        wrapper.create(BYTES, HINT, VARIANT, DURATION, 7, DURATION);
        verify(delegate).create(BYTES, HINT, VARIANT, DURATION, 7, DURATION);
    }

    @Test
    void delegates_get() {
        wrapper.get(BYTES, HINT, 7, DURATION);
        verify(delegate).get(BYTES, HINT, 7, DURATION);
    }

    @Test
    void delegates_replace() {
        wrapper.replace(BYTES, HINT, VARIANT, DURATION, 7, DURATION);
        verify(delegate).replace(BYTES, HINT, VARIANT, DURATION, 7, DURATION);
    }

    @Test
    void delegates_containsKey() {
        wrapper.containsKey(BYTES, HINT, 7, DURATION);
        verify(delegate).containsKey(BYTES, HINT, 7, DURATION);
    }

    @Test
    void delegates_remove() {
        wrapper.remove(BYTES, HINT, 7, DURATION);
        verify(delegate).remove(BYTES, HINT, 7, DURATION);
    }

    @Test
    void delegates_createQueue() {
        wrapper.createQueue(BYTES, HINT, VARIANTS, DURATION, 7, DURATION);
        verify(delegate).createQueue(BYTES, HINT, VARIANTS, DURATION, 7, DURATION);
    }

    @Test
    void delegates_createList() {
        wrapper.createList(BYTES, HINT, VARIANTS, DURATION, 7, DURATION);
        verify(delegate).createList(BYTES, HINT, VARIANTS, DURATION, 7, DURATION);
    }

    @Test
    void delegates_createVector() {
        wrapper.createVector(BYTES, HINT, VARIANTS, DURATION, 7, DURATION);
        verify(delegate).createVector(BYTES, HINT, VARIANTS, DURATION, 7, DURATION);
    }

    @Test
    void delegates_createSet() {
        wrapper.createSet(BYTES, HINT, VARIANTS, DURATION, 7, DURATION);
        verify(delegate).createSet(BYTES, HINT, VARIANTS, DURATION, 7, DURATION);
    }

    @Test
    void delegates_createOrderedSet() {
        wrapper.createOrderedSet(BYTES, HINT, OVARIANTS, DURATION, 7, DURATION);
        verify(delegate).createOrderedSet(BYTES, HINT, OVARIANTS, DURATION, 7, DURATION);
    }

    @Test
    void delegates_createMap() {
        wrapper.createMap(BYTES, HINT, MAP, DURATION, 7, DURATION);
        verify(delegate).createMap(BYTES, HINT, MAP, DURATION, 7, DURATION);
    }

    @Test
    void delegates_createOrderedMap() {
        wrapper.createOrderedMap(BYTES, HINT, OMAP, DURATION, 7, DURATION);
        verify(delegate).createOrderedMap(BYTES, HINT, OMAP, DURATION, 7, DURATION);
    }

    @Test
    void delegates_getSize() {
        wrapper.getSize(BYTES, HINT, 7, DURATION);
        verify(delegate).getSize(BYTES, HINT, 7, DURATION);
    }

    @Test
    void delegates_popHead() {
        wrapper.popHead(BYTES, HINT, 7, DURATION);
        verify(delegate).popHead(BYTES, HINT, 7, DURATION);
    }

    @Test
    void delegates_peekHead() {
        wrapper.peekHead(BYTES, HINT, 7, DURATION);
        verify(delegate).peekHead(BYTES, HINT, 7, DURATION);
    }

    @Test
    void delegates_peekTail() {
        wrapper.peekTail(BYTES, HINT, 7, DURATION);
        verify(delegate).peekTail(BYTES, HINT, 7, DURATION);
    }

    @Test
    void delegates_getAt() {
        wrapper.getAt(BYTES, HINT, 7, 7, DURATION);
        verify(delegate).getAt(BYTES, HINT, 7, 7, DURATION);
    }

    @Test
    void delegates_getElementWithWeight() {
        wrapper.getElementWithWeight(BYTES, HINT, 7, 7, DURATION);
        verify(delegate).getElementWithWeight(BYTES, HINT, 7, 7, DURATION);
    }

    @Test
    void delegates_getAndRemoveElementWithWeight() {
        wrapper.getAndRemoveElementWithWeight(BYTES, HINT, 7, 7, DURATION);
        verify(delegate).getAndRemoveElementWithWeight(BYTES, HINT, 7, 7, DURATION);
    }

    @Test
    void delegates_getList() {
        wrapper.getList(BYTES, HINT, 7, DURATION);
        verify(delegate).getList(BYTES, HINT, 7, DURATION);
    }

    @Test
    void delegates_getVector() {
        wrapper.getVector(BYTES, HINT, 7, DURATION);
        verify(delegate).getVector(BYTES, HINT, 7, DURATION);
    }

    @Test
    void delegates_getOrderedSet() {
        wrapper.getOrderedSet(BYTES, HINT, 7, DURATION);
        verify(delegate).getOrderedSet(BYTES, HINT, 7, DURATION);
    }

    @Test
    void delegates_getMap() {
        wrapper.getMap(BYTES, HINT, 7, DURATION);
        verify(delegate).getMap(BYTES, HINT, 7, DURATION);
    }

    @Test
    void delegates_getOrderedMap() {
        wrapper.getOrderedMap(BYTES, HINT, 7, DURATION);
        verify(delegate).getOrderedMap(BYTES, HINT, 7, DURATION);
    }

    @Test
    void delegates_getElementInRangeOrderedMap() {
        wrapper.getElementInRangeOrderedMap(BYTES, HINT, 5L, 5L, true, 7, DURATION);
        verify(delegate).getElementInRangeOrderedMap(BYTES, HINT, 5L, 5L, true, 7, DURATION);
    }

    @Test
    void delegates_getSet() {
        wrapper.getSet(BYTES, HINT, 7, DURATION);
        verify(delegate).getSet(BYTES, HINT, 7, DURATION);
    }

    @Test
    void delegates_getRange() {
        wrapper.getRange(BYTES, HINT, ContainerType.VECTOR, 7, 7, 7, DURATION);
        verify(delegate).getRange(BYTES, HINT, ContainerType.VECTOR, 7, 7, 7, DURATION);
    }

    @Test
    void delegates_getElementInRangeOrderedSet() {
        wrapper.getElementInRangeOrderedSet(BYTES, HINT, 5L, 5L, true, 7, DURATION);
        verify(delegate).getElementInRangeOrderedSet(BYTES, HINT, 5L, 5L, true, 7, DURATION);
    }

    @Test
    void delegates_getAndDeleteElementInRangeOrderedSet() {
        wrapper.getAndDeleteElementInRangeOrderedSet(BYTES, HINT, 5L, 5L, true, 7, DURATION);
        verify(delegate).getAndDeleteElementInRangeOrderedSet(BYTES, HINT, 5L, 5L, true, 7, DURATION);
    }

    @Test
    void delegates_getAndDeleteElementInRangeOrderedMap() {
        wrapper.getAndDeleteElementInRangeOrderedMap(BYTES, HINT, 5L, 5L, true, 7, DURATION);
        verify(delegate).getAndDeleteElementInRangeOrderedMap(BYTES, HINT, 5L, 5L, true, 7, DURATION);
    }

    @Test
    void delegates_getAndDeleteListElementsInRange() {
        wrapper.getAndDeleteListElementsInRange(BYTES, HINT, 5L, 5L, true, 7, DURATION);
        verify(delegate).getAndDeleteListElementsInRange(BYTES, HINT, 5L, 5L, true, 7, DURATION);
    }

    @Test
    void delegates_getAndDeleteVectorElementsInRange() {
        wrapper.getAndDeleteVectorElementsInRange(BYTES, HINT, 5L, 5L, true, 7, DURATION);
        verify(delegate).getAndDeleteVectorElementsInRange(BYTES, HINT, 5L, 5L, true, 7, DURATION);
    }

    @Test
    void delegates_getQueueElementsInRange() {
        wrapper.getQueueElementsInRange(BYTES, HINT, 5L, 5L, true, 7, DURATION);
        verify(delegate).getQueueElementsInRange(BYTES, HINT, 5L, 5L, true, 7, DURATION);
    }

    @Test
    void delegates_getAndDeleteQueueElementsInRange() {
        wrapper.getAndDeleteQueueElementsInRange(BYTES, HINT, 5L, 5L, true, 7, DURATION);
        verify(delegate).getAndDeleteQueueElementsInRange(BYTES, HINT, 5L, 5L, true, 7, DURATION);
    }

    @Test
    void delegates_addElementUnordered() {
        wrapper.addElementUnordered(BYTES, HINT, VARIANTS, 7, DURATION);
        verify(delegate).addElementUnordered(BYTES, HINT, VARIANTS, 7, DURATION);
    }

    @Test
    void delegates_pushTail() {
        wrapper.pushTail(BYTES, HINT, VARIANTS, 7, DURATION);
        verify(delegate).pushTail(BYTES, HINT, VARIANTS, 7, DURATION);
    }

    @Test
    void delegates_pushHead() {
        wrapper.pushHead(BYTES, HINT, VARIANTS, 7, DURATION);
        verify(delegate).pushHead(BYTES, HINT, VARIANTS, 7, DURATION);
    }

    @Test
    void delegates_addElementWithWeight() {
        wrapper.addElementWithWeight(BYTES, HINT, OVARIANTS, 7, DURATION);
        verify(delegate).addElementWithWeight(BYTES, HINT, OVARIANTS, 7, DURATION);
    }

    @Test
    void delegates_insertAt() {
        wrapper.insertAt(BYTES, HINT, VARIANTS, 7, 7, DURATION);
        verify(delegate).insertAt(BYTES, HINT, VARIANTS, 7, 7, DURATION);
    }

    @Test
    void delegates_insertBefore() {
        wrapper.insertBefore(BYTES, HINT, VARIANTS, VARIANT, 7, DURATION);
        verify(delegate).insertBefore(BYTES, HINT, VARIANTS, VARIANT, 7, DURATION);
    }

    @Test
    void delegates_insertAfter() {
        wrapper.insertAfter(BYTES, HINT, VARIANTS, VARIANT, 7, DURATION);
        verify(delegate).insertAfter(BYTES, HINT, VARIANTS, VARIANT, 7, DURATION);
    }

    @Test
    void delegates_popTail() {
        wrapper.popTail(BYTES, HINT, 7, DURATION);
        verify(delegate).popTail(BYTES, HINT, 7, DURATION);
    }

    @Test
    void delegates_popAt() {
        wrapper.popAt(BYTES, HINT, 7, 7, DURATION);
        verify(delegate).popAt(BYTES, HINT, 7, 7, DURATION);
    }

    @Test
    void delegates_deleteTail() {
        wrapper.deleteTail(BYTES, HINT, 7, DURATION);
        verify(delegate).deleteTail(BYTES, HINT, 7, DURATION);
    }

    @Test
    void delegates_deleteHead() {
        wrapper.deleteHead(BYTES, HINT, 7, DURATION);
        verify(delegate).deleteHead(BYTES, HINT, 7, DURATION);
    }

    @Test
    void delegates_removeAt() {
        wrapper.removeAt(BYTES, HINT, 5L, 5L, 7, DURATION);
        verify(delegate).removeAt(BYTES, HINT, 5L, 5L, 7, DURATION);
    }

    @Test
    void delegates_removeFromContainerByKeyAndValue() {
        wrapper.removeFromContainerByKeyAndValue(BYTES, HINT, PAYLOADS, VARIANTS, 7, DURATION);
        verify(delegate).removeFromContainerByKeyAndValue(BYTES, HINT, PAYLOADS, VARIANTS, 7, DURATION);
    }

    @Test
    void delegates_removeFromContainerByKey() {
        wrapper.removeFromContainerByKey(BYTES, HINT, PAYLOAD, 7, DURATION);
        verify(delegate).removeFromContainerByKey(BYTES, HINT, PAYLOAD, 7, DURATION);
    }

    @Test
    void delegates_removeFromContainerByKey_2() {
        wrapper.removeFromContainerByKey(BYTES, HINT, VARIANT, 7, DURATION);
        verify(delegate).removeFromContainerByKey(BYTES, HINT, VARIANT, 7, DURATION);
    }

    @Test
    void delegates_lock() {
        wrapper.lock(BYTES, HINT, LockType.WRITE_LOCK, 7, DURATION, DURATION);
        verify(delegate).lock(BYTES, HINT, LockType.WRITE_LOCK, 7, DURATION, DURATION);
    }

    @Test
    void delegates_unlock() {
        wrapper.unlock(BYTES, HINT, 7, DURATION);
        verify(delegate).unlock(BYTES, HINT, 7, DURATION);
    }

    @Test
    void delegates_exchange() {
        wrapper.exchange(BYTES, HINT, 5L, DURATION, 7, DURATION);
        verify(delegate).exchange(BYTES, HINT, 5L, DURATION, 7, DURATION);
    }

    @Test
    void delegates_exchange_2() {
        wrapper.exchange(BYTES, HINT, 5.0, DURATION, 7, DURATION);
        verify(delegate).exchange(BYTES, HINT, 5.0, DURATION, 7, DURATION);
    }

    @Test
    void delegates_add() {
        wrapper.add(BYTES, HINT, 5L, DURATION, 7, DURATION);
        verify(delegate).add(BYTES, HINT, 5L, DURATION, 7, DURATION);
    }

    @Test
    void delegates_add_2() {
        wrapper.add(BYTES, HINT, 5.0, DURATION, 7, DURATION);
        verify(delegate).add(BYTES, HINT, 5.0, DURATION, 7, DURATION);
    }

    @Test
    void delegates_sub() {
        wrapper.sub(BYTES, HINT, 5L, DURATION, 7, DURATION);
        verify(delegate).sub(BYTES, HINT, 5L, DURATION, 7, DURATION);
    }

    @Test
    void delegates_sub_2() {
        wrapper.sub(BYTES, HINT, 5.0, DURATION, 7, DURATION);
        verify(delegate).sub(BYTES, HINT, 5.0, DURATION, 7, DURATION);
    }

    @Test
    void delegates_and() {
        wrapper.and(BYTES, HINT, 5L, DURATION, 7, DURATION);
        verify(delegate).and(BYTES, HINT, 5L, DURATION, 7, DURATION);
    }

    @Test
    void delegates_or() {
        wrapper.or(BYTES, HINT, 5L, DURATION, 7, DURATION);
        verify(delegate).or(BYTES, HINT, 5L, DURATION, 7, DURATION);
    }

    @Test
    void delegates_xor() {
        wrapper.xor(BYTES, HINT, 5L, DURATION, 7, DURATION);
        verify(delegate).xor(BYTES, HINT, 5L, DURATION, 7, DURATION);
    }

    @Test
    void delegates_compareAndSet() {
        wrapper.compareAndSet(BYTES, HINT, 5L, 5L, DURATION, 7, DURATION);
        verify(delegate).compareAndSet(BYTES, HINT, 5L, 5L, DURATION, 7, DURATION);
    }

    @Test
    void delegates_compareAndSet_2() {
        wrapper.compareAndSet(BYTES, HINT, 5.0, 5.0, DURATION, 7, DURATION);
        verify(delegate).compareAndSet(BYTES, HINT, 5.0, 5.0, DURATION, 7, DURATION);
    }

    @Test
    void delegates_compareAndSetInContainer() {
        wrapper.compareAndSetInContainer(BYTES, HINT, BYTES, 5L, 5L, 7, DURATION);
        verify(delegate).compareAndSetInContainer(BYTES, HINT, BYTES, 5L, 5L, 7, DURATION);
    }

    @Test
    void delegates_compareAndSetInContainer_2() {
        wrapper.compareAndSetInContainer(BYTES, HINT, BYTES, 5.0, 5.0, 7, DURATION);
        verify(delegate).compareAndSetInContainer(BYTES, HINT, BYTES, 5.0, 5.0, 7, DURATION);
    }

    @Test
    void delegates_compareAndSetInContainer_3() {
        wrapper.compareAndSetInContainer(BYTES, HINT, OPAYLOAD, 5L, 5L, 7, DURATION);
        verify(delegate).compareAndSetInContainer(BYTES, HINT, OPAYLOAD, 5L, 5L, 7, DURATION);
    }

    @Test
    void delegates_compareAndSetInContainer_4() {
        wrapper.compareAndSetInContainer(BYTES, HINT, OPAYLOAD, 5.0, 5.0, 7, DURATION);
        verify(delegate).compareAndSetInContainer(BYTES, HINT, OPAYLOAD, 5.0, 5.0, 7, DURATION);
    }

    @Test
    void delegates_exchangeInContainer() {
        wrapper.exchangeInContainer(BYTES, HINT, BYTES, 5L, DURATION, 7, DURATION);
        verify(delegate).exchangeInContainer(BYTES, HINT, BYTES, 5L, DURATION, 7, DURATION);
    }

    @Test
    void delegates_exchangeInContainer_2() {
        wrapper.exchangeInContainer(BYTES, HINT, BYTES, 5.0, DURATION, 7, DURATION);
        verify(delegate).exchangeInContainer(BYTES, HINT, BYTES, 5.0, DURATION, 7, DURATION);
    }

    @Test
    void delegates_exchangeInContainer_3() {
        wrapper.exchangeInContainer(BYTES, HINT, 5L, 5L, DURATION, 7, DURATION);
        verify(delegate).exchangeInContainer(BYTES, HINT, 5L, 5L, DURATION, 7, DURATION);
    }

    @Test
    void delegates_exchangeInContainer_4() {
        wrapper.exchangeInContainer(BYTES, HINT, 5L, 5.0, DURATION, 7, DURATION);
        verify(delegate).exchangeInContainer(BYTES, HINT, 5L, 5.0, DURATION, 7, DURATION);
    }

    @Test
    void delegates_addInContainer() {
        wrapper.addInContainer(BYTES, HINT, BYTES, 5L, DURATION, 7, DURATION);
        verify(delegate).addInContainer(BYTES, HINT, BYTES, 5L, DURATION, 7, DURATION);
    }

    @Test
    void delegates_addInContainer_2() {
        wrapper.addInContainer(BYTES, HINT, BYTES, 5.0, DURATION, 7, DURATION);
        verify(delegate).addInContainer(BYTES, HINT, BYTES, 5.0, DURATION, 7, DURATION);
    }

    @Test
    void delegates_addInContainer_3() {
        wrapper.addInContainer(BYTES, HINT, 5L, 5L, DURATION, 7, DURATION);
        verify(delegate).addInContainer(BYTES, HINT, 5L, 5L, DURATION, 7, DURATION);
    }

    @Test
    void delegates_addInContainer_4() {
        wrapper.addInContainer(BYTES, HINT, 5L, 5.0, DURATION, 7, DURATION);
        verify(delegate).addInContainer(BYTES, HINT, 5L, 5.0, DURATION, 7, DURATION);
    }

    @Test
    void delegates_subInContainer() {
        wrapper.subInContainer(BYTES, HINT, BYTES, 5L, DURATION, 7, DURATION);
        verify(delegate).subInContainer(BYTES, HINT, BYTES, 5L, DURATION, 7, DURATION);
    }

    @Test
    void delegates_subInContainer_2() {
        wrapper.subInContainer(BYTES, HINT, BYTES, 5.0, DURATION, 7, DURATION);
        verify(delegate).subInContainer(BYTES, HINT, BYTES, 5.0, DURATION, 7, DURATION);
    }

    @Test
    void delegates_subInContainer_3() {
        wrapper.subInContainer(BYTES, HINT, 5L, 5L, DURATION, 7, DURATION);
        verify(delegate).subInContainer(BYTES, HINT, 5L, 5L, DURATION, 7, DURATION);
    }

    @Test
    void delegates_subInContainer_4() {
        wrapper.subInContainer(BYTES, HINT, 5L, 5.0, DURATION, 7, DURATION);
        verify(delegate).subInContainer(BYTES, HINT, 5L, 5.0, DURATION, 7, DURATION);
    }

    @Test
    void delegates_andInContainer() {
        wrapper.andInContainer(BYTES, HINT, BYTES, 5L, DURATION, 7, DURATION);
        verify(delegate).andInContainer(BYTES, HINT, BYTES, 5L, DURATION, 7, DURATION);
    }

    @Test
    void delegates_andInContainer_2() {
        wrapper.andInContainer(BYTES, HINT, 5L, 5L, DURATION, 7, DURATION);
        verify(delegate).andInContainer(BYTES, HINT, 5L, 5L, DURATION, 7, DURATION);
    }

    @Test
    void delegates_orInContainer() {
        wrapper.orInContainer(BYTES, HINT, BYTES, 5L, DURATION, 7, DURATION);
        verify(delegate).orInContainer(BYTES, HINT, BYTES, 5L, DURATION, 7, DURATION);
    }

    @Test
    void delegates_orInContainer_2() {
        wrapper.orInContainer(BYTES, HINT, 5L, 5L, DURATION, 7, DURATION);
        verify(delegate).orInContainer(BYTES, HINT, 5L, 5L, DURATION, 7, DURATION);
    }

    @Test
    void delegates_xorInContainer() {
        wrapper.xorInContainer(BYTES, HINT, BYTES, 5L, DURATION, 7, DURATION);
        verify(delegate).xorInContainer(BYTES, HINT, BYTES, 5L, DURATION, 7, DURATION);
    }

    @Test
    void delegates_xorInContainer_2() {
        wrapper.xorInContainer(BYTES, HINT, 5L, 5L, DURATION, 7, DURATION);
        verify(delegate).xorInContainer(BYTES, HINT, 5L, 5L, DURATION, 7, DURATION);
    }

    @Test
    void delegates_getInContainer() {
        wrapper.getInContainer(BYTES, HINT, BYTES, 7, DURATION);
        verify(delegate).getInContainer(BYTES, HINT, BYTES, 7, DURATION);
    }

    @Test
    void delegates_popInContainer() {
        wrapper.popInContainer(BYTES, HINT, BYTES, 7, DURATION);
        verify(delegate).popInContainer(BYTES, HINT, BYTES, 7, DURATION);
    }

    @Test
    void delegates_containsKey_2() {
        wrapper.containsKey(BYTES, HINT, BYTES, 7, DURATION);
        verify(delegate).containsKey(BYTES, HINT, BYTES, 7, DURATION);
    }

    @Test
    void delegates_update() {
        wrapper.update(BYTES, HINT, BYTES, VARIANT, 7, DURATION);
        verify(delegate).update(BYTES, HINT, BYTES, VARIANT, 7, DURATION);
    }

    @Test
    void delegates_update_2() {
        wrapper.update(BYTES, HINT, OPAYLOAD, 5L, 7, DURATION);
        verify(delegate).update(BYTES, HINT, OPAYLOAD, 5L, 7, DURATION);
    }

    @Test
    void delegates_incrementOrder() {
        wrapper.incrementOrder(BYTES, HINT, OPAYLOAD, 5L, 7, DURATION);
        verify(delegate).incrementOrder(BYTES, HINT, OPAYLOAD, 5L, 7, DURATION);
    }

    @Test
    void delegates_remove_2() {
        wrapper.remove(BYTES, HINT, BYTES, 7, DURATION);
        verify(delegate).remove(BYTES, HINT, BYTES, 7, DURATION);
    }

    @Test
    void delegates_putAll() {
        wrapper.putAll(BYTES, HINT, PAYLOADS, VARIANTS, 7, DURATION);
        verify(delegate).putAll(BYTES, HINT, PAYLOADS, VARIANTS, 7, DURATION);
    }

    @Test
    void delegates_addElementOrderedMap() {
        wrapper.addElementOrderedMap(BYTES, HINT, OPAYLOADS, VARIANTS, 7, DURATION);
        verify(delegate).addElementOrderedMap(BYTES, HINT, OPAYLOADS, VARIANTS, 7, DURATION);
    }
}
