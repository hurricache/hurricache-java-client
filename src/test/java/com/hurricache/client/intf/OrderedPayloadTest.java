package com.hurricache.client.intf;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class OrderedPayloadTest {

    @Test
    void factoryOverloadsAreEquivalent() {
        byte[] data = {1, 2};
        OrderedPayload a = OrderedPayload.of(7L, data);
        OrderedPayload b = OrderedPayload.of(7L, data.clone());
        OrderedPayload c = OrderedPayload.of(data.clone(), 7L);
        OrderedPayload d = OrderedPayload.of(data.clone(), Long.valueOf(7L));
        assertEquals(a, b);
        assertEquals(a, c);
        assertEquals(a, d);
        assertEquals(7L, a.getOrder());
        assertArrayEquals(data, a.getValue());
    }

    @Test
    void constructorWithoutOrderIsUnordered() {
        OrderedPayload payload = new OrderedPayload(new byte[]{1});
        assertNull(payload.getOrder());
        assertFalse(payload.isOrdered());
        assertTrue(OrderedPayload.of(1L, new byte[]{1}).isOrdered());
    }

    @Test
    void equalityConsidersOrderAndValue() {
        assertEquals(OrderedPayload.of(1L, new byte[]{1}), OrderedPayload.of(1L, new byte[]{1}));
        assertEquals(OrderedPayload.of(1L, new byte[]{1}).hashCode(), OrderedPayload.of(1L, new byte[]{1}).hashCode());
        assertNotEquals(OrderedPayload.of(1L, new byte[]{1}), OrderedPayload.of(2L, new byte[]{1}));
        assertNotEquals(OrderedPayload.of(1L, new byte[]{1}), OrderedPayload.of(1L, new byte[]{2}));
        assertNotEquals(OrderedPayload.of(1L, new byte[]{1}), null);
        assertNotEquals(OrderedPayload.of(1L, new byte[]{1}), "x");
    }

    @Test
    void nullOrderEquality() {
        assertEquals(new OrderedPayload(new byte[]{1}), new OrderedPayload(new byte[]{1}));
        assertNotEquals(new OrderedPayload(new byte[]{1}), OrderedPayload.of(1L, new byte[]{1}));
    }

    @Test
    void toStringContainsOrder() {
        assertTrue(OrderedPayload.of(9L, new byte[]{1}).toString().contains("order=9"));
    }
}
