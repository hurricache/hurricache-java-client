package com.hurricache.client.intf;

import java.nio.charset.StandardCharsets;

public final class MoveEndpoint {
    private final byte[] key;
    private final KeyHintData hint;
    private final Object selector;

    private MoveEndpoint(byte[] key, KeyHintData hint, Object selector) {
        if (key == null) throw new NullPointerException("key");
        this.key = key;
        this.hint = hint;
        this.selector = selector;
    }

    public static MoveEndpoint scalar(byte[] key, KeyHintData hint) {
        return new MoveEndpoint(key, hint, null);
    }

    public static MoveEndpoint scalar(byte[] key) {
        return scalar(key, null);
    }

    public static MoveEndpoint scalar(String key) {
        return scalar(key.getBytes(StandardCharsets.UTF_8), null);
    }

    public static MoveEndpoint at(byte[] key, long index) {
        return new MoveEndpoint(key, null, index);
    }

    public static MoveEndpoint at(byte[] key, KeyHintData hint, long index) {
        return new MoveEndpoint(key, hint, index);
    }

    public static MoveEndpoint at(String key, long index) {
        return at(key.getBytes(StandardCharsets.UTF_8), index);
    }

    public static MoveEndpoint atTail(String key) {
        return at(key, -1L);
    }

    public static MoveEndpoint atTail(byte[] key, KeyHintData hint) {
        return at(key, hint, -1L);
    }

    public static MoveEndpoint keyed(byte[] key, byte[] elementKey) {
        return new MoveEndpoint(key, null, Payload.of(elementKey));
    }

    public static MoveEndpoint keyed(byte[] key, KeyHintData hint, byte[] elementKey) {
        return new MoveEndpoint(key, hint, Payload.of(elementKey));
    }

    public static MoveEndpoint keyed(String key, String elementKey) {
        return keyed(key.getBytes(StandardCharsets.UTF_8), elementKey.getBytes(StandardCharsets.UTF_8));
    }

    public static MoveEndpoint ordered(byte[] key, OrderedPayload selector) {
        return new MoveEndpoint(key, null, selector);
    }

    public static MoveEndpoint ordered(byte[] key, KeyHintData hint, OrderedPayload selector) {
        return new MoveEndpoint(key, hint, selector);
    }

    public static MoveEndpoint ordered(String key, OrderedPayload selector) {
        return ordered(key.getBytes(StandardCharsets.UTF_8), selector);
    }

    public static MoveEndpoint setDestination(byte[] key) {
        return keyed(key, new byte[0]);
    }

    public static MoveEndpoint setDestination(byte[] key, KeyHintData hint) {
        return keyed(key, hint, new byte[0]);
    }

    public static MoveEndpoint setDestination(String key) {
        return setDestination(key.getBytes(StandardCharsets.UTF_8));
    }

    public byte[] getKey() {
        return key;
    }

    public KeyHintData getHint() {
        return hint;
    }

    public Object getSelector() {
        return selector;
    }
}
