package com.hurricache.client.intf;

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;

public interface HurriCacheClientQueue extends HurriCacheClientInterfaceCommon,HurriCacheClientDequeBased {
    /**
     * Creates a Queue container.
     *
     * @param key          target container key in byte array form.
     * @param keyHint      optional key routing hint.
     * @param initialValue initial sequence of {@link Variant} elements.
     * @param ttl          container expiration duration.
     * @param clientId     identifier of the issuing client.
     * @param timeout      execution timeout duration.
     * @return a {@link CompletableFuture} with created {@link KeyHintData}.
     */
    CompletableFuture<KeyHintData> createQueue(byte[] key, KeyHintData keyHint, List<Variant> initialValue,
                                               Duration ttl,
                                               int clientId,
                                               Duration timeout);

    default CompletableFuture<KeyHintData> createQueue(String key, KeyHintData keyHint, List<Variant> initialValue,
                                                       Duration ttl, int clientId, Duration timeout) {
        return createQueue(serializeKey(key), keyHint, initialValue, ttl, clientId, timeout);
    }

    default CompletableFuture<KeyHintData> createQueue(byte[] key, List<Variant> initialValue, Duration ttl) {
        return createQueue(key, null, initialValue, ttl, getDefaultClientId(), getDefaultTimeout());
    }

    default CompletableFuture<KeyHintData> createQueue(String key) {
        return createQueue(serializeKey(key), null,
                           Collections.emptyList(),
                           getDefaultTtl(),
                           getDefaultClientId(),
                           getDefaultTimeout());
    }

    default CompletableFuture<KeyHintData> createQueue(byte[] key, List<Variant> initialValue) {
        return createQueue(key, null, initialValue == null
                                      ? Collections.emptyList()
                                      : initialValue, getDefaultTtl(), getDefaultClientId(), getDefaultTimeout());
    }

    default CompletableFuture<KeyHintData> createQueue(String key, List<Variant> initialValue) {
        return createQueue(serializeKey(key), null, initialValue == null
                                                    ? Collections.emptyList()
                                                    : initialValue, getDefaultTtl(), getDefaultClientId(), getDefaultTimeout());
    }

    default CompletableFuture<KeyHintData> createQueue(String key, KeyHintData keyHint, List<Variant> initialValue) {
        return createQueue(serializeKey(key), keyHint, initialValue == null
                                                    ? Collections.emptyList()
                                                    : initialValue, getDefaultTtl(), getDefaultClientId(), getDefaultTimeout());
    }

    /**
     * Creates a Queue container with the default TTL and default execution timeout.
     *
     * @param key          target container key in String form (UTF-8 encoded).
     * @param keyHint      optional key routing hint.
     * @param initialValue initial sequence of {@link Variant} elements.
     * @param clientId     identifier of the issuing client.
     * @return a {@link CompletableFuture} with created {@link KeyHintData}.
     */
    default CompletableFuture<KeyHintData> createQueue(String key, KeyHintData keyHint, List<Variant> initialValue,
                                                       int clientId) {
        return createQueue(serializeKey(key), keyHint, initialValue == null
                                                    ? Collections.emptyList()
                                                    : initialValue, getDefaultTtl(), clientId, getDefaultTimeout());
    }

    /**
     * Creates a Queue container with the default TTL and default execution timeout.
     *
     * @param key          target container key in byte array form.
     * @param keyHint      optional key routing hint.
     * @param initialValue initial sequence of {@link Variant} elements.
     * @param clientId     identifier of the issuing client.
     * @return a {@link CompletableFuture} with created {@link KeyHintData}.
     */
    default CompletableFuture<KeyHintData> createQueue(byte[] key, KeyHintData keyHint, List<Variant> initialValue,
                                                       int clientId) {
        return createQueue(key, keyHint, initialValue == null
                                         ? Collections.emptyList()
                                         : initialValue, getDefaultTtl(), clientId, getDefaultTimeout());
    }

    /**
     * Creates a Queue container with the default TTL, default client id and default execution timeout.
     *
     * @param key          target container key in byte array form.
     * @param keyHint      optional key routing hint.
     * @param initialValue initial sequence of {@link Variant} elements.
     * @return a {@link CompletableFuture} with created {@link KeyHintData}.
     */
    default CompletableFuture<KeyHintData> createQueue(byte[] key, KeyHintData keyHint, List<Variant> initialValue) {
        return createQueue(key, keyHint, initialValue == null
                                         ? Collections.emptyList()
                                         : initialValue, getDefaultTtl(), getDefaultClientId(), getDefaultTimeout());
    }

    /**
     * Streams elements of a Queue in the index range without removing them (peek window).
     * Index 0 is the head (oldest element); {@code end} is inclusive; a negative {@code end}
     * means "through the tail". {@code reverse=true} only reverses the return order;
     * the selected set is always positions {@code [start, end]} from the head.
     *
     * @param key      target container key in byte array form.
     * @param hint     optional key routing hint.
     * @param start    start index from the head (0 = head).
     * @param end      end index, inclusive; negative = through the tail.
     * @param reverse  stream from the tail side if true.
     * @param clientId identifier of the issuing client.
     * @param timeout  execution timeout duration.
     * @return a {@link CompletableFuture} containing the elements in range.
     */
    CompletableFuture<List<Variant>> getQueueElementsInRange(byte[] key,
                                                             KeyHintData hint,
                                                             long start,
                                                             long end,
                                                             boolean reverse,
                                                             int clientId,
                                                             Duration timeout);

    default CompletableFuture<List<Variant>> getQueueElementsInRange(String key,
                                                                     KeyHintData hint,
                                                                     long start,
                                                                     long end,
                                                                     boolean reverse) {
        return getQueueElementsInRange(serializeKey(key), hint, start, end, reverse,
                                       getDefaultClientId(), getDefaultTimeout());
    }

    default CompletableFuture<List<Variant>> getQueueElementsInRange(String key, long start, long end) {
        return getQueueElementsInRange(serializeKey(key), null, start, end, false,
                                       getDefaultClientId(), getDefaultTimeout());
    }

    /**
     * Atomically streams and removes elements of a Queue in the index range (pop batch).
     * {@code start=0, end=N-1} pops the N oldest elements in FIFO order;
     * a negative {@code end} drains through the tail. {@code reverse=true} only reverses
     * the return order; the removed set is always positions {@code [start, end]} from the head.
     *
     * @param key      target container key in byte array form.
     * @param hint     optional key routing hint.
     * @param start    start index from the head (0 = head).
     * @param end      end index, inclusive; negative = through the tail.
     * @param reverse  pop from the tail side if true.
     * @param clientId identifier of the issuing client.
     * @param timeout  execution timeout duration.
     * @return a {@link CompletableFuture} containing the removed elements.
     */
    CompletableFuture<List<Variant>> getAndDeleteQueueElementsInRange(byte[] key,
                                                                      KeyHintData hint,
                                                                      long start,
                                                                      long end,
                                                                      boolean reverse,
                                                                      int clientId,
                                                                      Duration timeout);

    default CompletableFuture<List<Variant>> getAndDeleteQueueElementsInRange(String key,
                                                                              KeyHintData hint,
                                                                              long start,
                                                                              long end,
                                                                              boolean reverse) {
        return getAndDeleteQueueElementsInRange(serializeKey(key), hint, start, end, reverse,
                                                getDefaultClientId(), getDefaultTimeout());
    }

    default CompletableFuture<List<Variant>> getAndDeleteQueueElementsInRange(String key, long start, long end) {
        return getAndDeleteQueueElementsInRange(serializeKey(key), null, start, end, false,
                                                getDefaultClientId(), getDefaultTimeout());
    }

    /**
     * Atomically pops up to {@code count} oldest elements from the head of the queue (FIFO batch pop).
     * Returns fewer elements when the queue holds less than {@code count}.
     */
    default CompletableFuture<List<Variant>> popQueueHead(String key, long count) {
        return getAndDeleteQueueElementsInRange(serializeKey(key), null, 0, count - 1, false,
                                                getDefaultClientId(), getDefaultTimeout());
    }

    default CompletableFuture<List<Variant>> popQueueHead(String key, KeyHintData hint, long count) {
        return getAndDeleteQueueElementsInRange(serializeKey(key), hint, 0, count - 1, false,
                                                getDefaultClientId(), getDefaultTimeout());
    }
}