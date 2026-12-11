package com.hurricache.client;

import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Constructor surface of FastCacheAsyncStandaloneClient: wrappers built from
 * host/port must create a live delegate with the expected defaults.
 */
class FastCacheAsyncStandaloneClientConstructorTest {

    @Test
    void hostPortConstructorBuildsWorkingClient() {
        FastCacheAsyncStandaloneClient client =
                new FastCacheAsyncStandaloneClient("127.0.0.1", 1, 42, Duration.ofSeconds(3));
        assertEquals(42, client.getDefaultClientId());
        assertEquals(Duration.ofSeconds(3), client.getDefaultTimeout());
        assertTrue(client.getTarget().contains("127.0.0.1"));
        client.shutdown();
    }

    @Test
    void tlsConstructorBuildsWorkingClient() {
        FastCacheAsyncStandaloneClient client =
                new FastCacheAsyncStandaloneClient("127.0.0.1", 1, 42, Duration.ofSeconds(3),
                        TlsConfig.builder().build());
        assertEquals(42, client.getDefaultClientId());
        client.shutdown();
    }

    @Test
    void simpleClientChannelConstructorKeepsDefaults() {
        FastCacheAsyncSimpleClient simple = new FastCacheAsyncSimpleClient(
                NettyChannelBuilder.forAddress("127.0.0.1", 1).usePlaintext().build(), 9, Duration.ofSeconds(2));
        assertEquals(9, simple.getDefaultClientId());
        assertEquals(Duration.ofSeconds(2), simple.getDefaultTimeout());
        assertNull(simple.getDefaultTtl());
        simple.shutdown();
    }
}
