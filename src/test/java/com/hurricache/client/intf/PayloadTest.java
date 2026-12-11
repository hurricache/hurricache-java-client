package com.hurricache.client.intf;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class PayloadTest {

    @Test
    void ofWrapsBytes() {
        byte[] data = {1, 2, 3};
        Payload payload = Payload.of(data);
        assertArrayEquals(data, payload.getValue());
    }

    @Test
    void equalityByContent() {
        assertEquals(Payload.of(new byte[]{1, 2}), Payload.of(new byte[]{1, 2}));
        assertEquals(Payload.of(new byte[]{1, 2}).hashCode(), Payload.of(new byte[]{1, 2}).hashCode());
        assertNotEquals(Payload.of(new byte[]{1, 2}), Payload.of(new byte[]{1, 3}));
        assertNotEquals(Payload.of(new byte[]{1, 2}), Payload.of(new byte[]{1, 2, 3}));
    }

    @Test
    void notEqualToNullOrOtherTypes() {
        Payload payload = Payload.of(new byte[]{1});
        assertNotEquals(payload, null);
        assertNotEquals(payload, new byte[]{1});
    }

    @Test
    void emptyPayload() {
        Payload payload = Payload.of(new byte[0]);
        assertEquals(0, payload.getValue().length);
        assertEquals(Payload.of(new byte[0]), payload);
    }

    @Test
    void toStringMentionsPayload() {
        assertTrue(Payload.of(new byte[]{5}).toString().contains("Payload"));
    }
}
