package com.hurricache.utils;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class PairTest {

    @Test
    void ofExposesFields() {
        Pair<String, Integer> pair = Pair.of("a", 1);
        assertEquals("a", pair.first);
        assertEquals(1, pair.second);
    }

    @Test
    void equality() {
        assertEquals(Pair.of("a", 1), Pair.of("a", 1));
        assertEquals(Pair.of("a", 1).hashCode(), Pair.of("a", 1).hashCode());
        assertNotEquals(Pair.of("a", 1), Pair.of("b", 1));
        assertNotEquals(Pair.of("a", 1), Pair.of("a", 2));
        assertNotEquals(Pair.of("a", 1), null);
        assertNotEquals(Pair.of("a", 1), "a");
    }

    @Test
    void nullFields() {
        Pair<String, String> pair = Pair.of(null, null);
        assertNull(pair.first);
        assertNull(pair.second);
        assertEquals(Pair.of(null, null), pair);
        assertNotEquals(pair, Pair.of("x", null));
    }

    @Test
    void toStringContainsValues() {
        String s = Pair.of("key", 42).toString();
        assertTrue(s.contains("key"));
        assertTrue(s.contains("42"));
    }
}
