package com.hurricache.utils;

import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

import static org.junit.jupiter.api.Assertions.*;

class CompletableFutureObserverTest {

    @Test
    void completesWithLastValue() {
        CompletableFuture<String> future = new CompletableFuture<>();
        CompletableFutureObserver<String, String> observer = new CompletableFutureObserver<>(future);
        observer.onNext("first");
        observer.onNext("second");
        assertFalse(future.isDone());
        observer.onCompleted();
        assertEquals("second", future.join());
    }

    @Test
    void completesWithNullWhenNoValue() {
        CompletableFuture<String> future = new CompletableFuture<>();
        CompletableFutureObserver<String, String> observer = new CompletableFutureObserver<>(future);
        observer.onCompleted();
        assertNull(future.join());
    }

    @Test
    void mappingFunctionIsApplied() {
        CompletableFuture<Integer> future = new CompletableFuture<>();
        CompletableFutureObserver<String, Integer> observer =
                new CompletableFutureObserver<>(future, String::length);
        observer.onNext("abcd");
        observer.onCompleted();
        assertEquals(4, future.join());
    }

    @Test
    void errorCompletesExceptionally() {
        CompletableFuture<String> future = new CompletableFuture<>();
        CompletableFutureObserver<String, String> observer = new CompletableFutureObserver<>(future);
        RuntimeException failure = new RuntimeException("boom");
        observer.onError(failure);
        assertTrue(future.isCompletedExceptionally());
        ExecutionException e = assertThrows(ExecutionException.class, future::get);
        assertSame(failure, e.getCause());
    }
}
