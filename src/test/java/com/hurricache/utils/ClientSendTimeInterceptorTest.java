package com.hurricache.utils;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.Metadata;
import io.grpc.MethodDescriptor;
import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class ClientSendTimeInterceptorTest {

    @Test
    void metadataRoundTripsTimestamp() {
        Metadata metadata = new Metadata();
        long now = System.currentTimeMillis();
        metadata.put(ClientSendTimeInterceptor.CLIENT_TS_KEY, now);
        assertEquals(now, metadata.get(ClientSendTimeInterceptor.CLIENT_TS_KEY));
    }

    @Test
    void interceptCallAttachesTimestampHeader() {
        AtomicReference<Metadata> captured = new AtomicReference<>();
        Channel fakeChannel = new Channel() {
            @Override
            public <ReqT, RespT> ClientCall<ReqT, RespT> newCall(MethodDescriptor<ReqT, RespT> method,
                                                                 CallOptions callOptions) {
                return new ClientCall<>() {
                    @Override
                    public void start(Listener<RespT> responseListener, Metadata headers) {
                        captured.set(headers);
                    }

                    @Override
                    public void request(int numMessages) {
                    }

                    @Override
                    public void cancel(String message, Throwable cause) {
                    }

                    @Override
                    public void halfClose() {
                    }

                    @Override
                    public void sendMessage(ReqT message) {
                    }
                };
            }

            @Override
            public String authority() {
                return "fake";
            }
        };

        MethodDescriptor<String, String> method = MethodDescriptor.<String, String>newBuilder()
                .setType(MethodDescriptor.MethodType.UNARY)
                .setFullMethodName("test.Service/Call")
                .setRequestMarshaller(new StringMarshaller())
                .setResponseMarshaller(new StringMarshaller())
                .build();

        long before = System.currentTimeMillis();
        ClientCall<String, String> call =
                ClientSendTimeInterceptor.INSTANCE.interceptCall(method, CallOptions.DEFAULT, fakeChannel);
        call.start(new ClientCall.Listener<>() {}, new Metadata());
        long after = System.currentTimeMillis();

        Long ts = captured.get().get(ClientSendTimeInterceptor.CLIENT_TS_KEY);
        assertNotNull(ts);
        assertTrue(ts >= before && ts <= after, "ts=" + ts);
    }

    private static final class StringMarshaller implements MethodDescriptor.Marshaller<String> {
        @Override
        public java.io.InputStream stream(String value) {
            return new java.io.ByteArrayInputStream(value.getBytes());
        }

        @Override
        public String parse(java.io.InputStream stream) {
            return "";
        }
    }
}
