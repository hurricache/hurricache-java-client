package com.hurricache.client.intf;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class KeyHintDataTest {

    @Test
    void twoArgFactorySetsRelayedFalse() {
        KeyHintData hint = KeyHintData.of(10, 20);
        assertEquals(10, hint.getStrong_hash());
        assertEquals(20, hint.getWeek_hash());
        assertFalse(hint.isWasRelayed());
    }

    @Test
    void threeArgFactorySetsRelayed() {
        assertTrue(KeyHintData.of(10, 20, true).isWasRelayed());
        assertFalse(KeyHintData.of(10, 20, false).isWasRelayed());
    }

    @Test
    void hasHashChecks() {
        KeyHintData both = KeyHintData.of(10, 20);
        assertTrue(both.hasStrongHash());
        assertTrue(both.hasWeekHash());

        KeyHintData strongOnly = KeyHintData.of(10, null);
        assertTrue(strongOnly.hasStrongHash());
        assertFalse(strongOnly.hasWeekHash());

        KeyHintData weakOnly = KeyHintData.of(null, 20);
        assertFalse(weakOnly.hasStrongHash());
        assertTrue(weakOnly.hasWeekHash());

        KeyHintData none = KeyHintData.of(null, null);
        assertFalse(none.hasStrongHash());
        assertFalse(none.hasWeekHash());
    }

    @Test
    void equalityIgnoresWasRelayed() {
        assertEquals(KeyHintData.of(10, 20), KeyHintData.of(10, 20, true));
        assertEquals(KeyHintData.of(10, 20).hashCode(), KeyHintData.of(10, 20, true).hashCode());
    }

    @Test
    void inequality() {
        KeyHintData base = KeyHintData.of(10, 20);
        assertNotEquals(base, KeyHintData.of(11, 20));
        assertNotEquals(base, KeyHintData.of(10, 21));
        assertNotEquals(base, KeyHintData.of(null, 20));
        assertNotEquals(base, null);
        assertNotEquals(base, "not a hint");
    }

    @Test
    void toStringContainsFields() {
        String s = KeyHintData.of(10, 20, true).toString();
        assertTrue(s.contains("10"));
        assertTrue(s.contains("20"));
        assertTrue(s.contains("wasRelayed=true"));
    }
}
