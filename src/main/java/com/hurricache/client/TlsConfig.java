package com.hurricache.client;

import io.grpc.netty.shaded.io.grpc.netty.GrpcSslContexts;
import io.grpc.netty.shaded.io.grpc.netty.NettyChannelBuilder;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContext;
import io.grpc.netty.shaded.io.netty.handler.ssl.SslContextBuilder;

import javax.net.ssl.SSLException;
import javax.net.ssl.TrustManager;
import javax.net.ssl.X509TrustManager;
import java.io.File;
import java.security.cert.X509Certificate;

/**
 * TLS configuration for HurriCache clients, mirroring the server-side
 * {@code tls} section semantics:
 * <ul>
 *   <li>no {@code TlsConfig} (null) -&gt; plaintext channel, as before;</li>
 *   <li>{@code caFile} set -&gt; the server chain is verified against this CA.
 *       Hostname verification follows gRPC-Netty rules: it is performed
 *       against the channel authority (host) unless {@link #getServerName()}
 *       is set, in which case the expected name is overridden. For
 *       self-signed/internal certificates whose CN does not match the host,
 *       pass {@code serverName} (e.g. the CN of the certificate);</li>
 *   <li>{@code caFile} not set -&gt; encryption only, the server is not
 *       verified (trust-all);</li>
 *   <li>{@code certFile} + {@code keyFile} -&gt; client certificate for mTLS
 *       (mandatory when the server has {@code ca} configured in its tls
 *       section).</li>
 * </ul>
 */
public final class TlsConfig {

    private static final TrustManager TRUST_ALL = new X509TrustManager() {
        @Override
        public void checkClientTrusted(X509Certificate[] chain, String authType) {
        }

        @Override
        public void checkServerTrusted(X509Certificate[] chain, String authType) {
        }

        @Override
        public X509Certificate[] getAcceptedIssuers() {
            return new X509Certificate[0];
        }
    };

    private final File caFile;
    private final File certFile;
    private final File keyFile;
    private final String serverName;

    private TlsConfig(Builder builder) {
        this.caFile = builder.caFile;
        this.certFile = builder.certFile;
        this.keyFile = builder.keyFile;
        this.serverName = builder.serverName;
        if ((certFile == null) != (keyFile == null)) {
            throw new IllegalArgumentException("TlsConfig: certFile and keyFile must be set together");
        }
        if (caFile != null && !caFile.isFile()) {
            throw new IllegalArgumentException("TlsConfig: caFile is not a readable file: " + caFile);
        }
        if (certFile != null && !certFile.isFile()) {
            throw new IllegalArgumentException("TlsConfig: certFile is not a readable file: " + certFile);
        }
        if (keyFile != null && !keyFile.isFile()) {
            throw new IllegalArgumentException("TlsConfig: keyFile is not a readable file: " + keyFile);
        }
    }

    public File getCaFile() {
        return caFile;
    }

    public String getServerName() {
        return serverName;
    }

    /** Builds the Netty client SSL context. */
    SslContext buildSslContext() throws SSLException {
        SslContextBuilder builder = GrpcSslContexts.forClient();
        if (caFile != null) {
            builder.trustManager(caFile);
        } else {
            // No CA: encryption only, the server is not verified.
            builder.trustManager(TRUST_ALL);
        }
        if (certFile != null) {
            builder.keyManager(certFile, keyFile);
        }
        return builder.build();
    }

    /** Applies this TLS config to a channel builder (instead of usePlaintext). */
    NettyChannelBuilder applyTo(NettyChannelBuilder builder) {
        try {
            builder.sslContext(buildSslContext());
            if (serverName != null) {
                builder.overrideAuthority(serverName);
            }
            return builder;
        } catch (SSLException e) {
            throw new IllegalStateException("TlsConfig: failed to build SSL context", e);
        }
    }

    public static Builder builder() {
        return new Builder();
    }

    public static final class Builder {
        private File caFile;
        private File certFile;
        private File keyFile;
        private String serverName;

        private Builder() {
        }

        /** Root CA PEM used to verify the server. Omit for encryption-only mode. */
        public Builder caFile(File caFile) {
            this.caFile = caFile;
            return this;
        }

        public Builder caFile(String caFile) {
            return caFile(caFile == null ? null : new File(caFile));
        }

        /** Client certificate PEM for mTLS (must be set together with keyFile). */
        public Builder certFile(File certFile) {
            this.certFile = certFile;
            return this;
        }

        public Builder certFile(String certFile) {
            return certFile(certFile == null ? null : new File(certFile));
        }

        /** Client private key PEM for mTLS (must be set together with certFile). */
        public Builder keyFile(File keyFile) {
            this.keyFile = keyFile;
            return this;
        }

        public Builder keyFile(String keyFile) {
            return keyFile(keyFile == null ? null : new File(keyFile));
        }

        /**
         * Expected server certificate name: overrides the authority used for
         * hostname verification (and SNI). Use when the certificate CN does
         * not match the host.
         */
        public Builder serverName(String serverName) {
            this.serverName = serverName;
            return this;
        }

        public TlsConfig build() {
            return new TlsConfig(this);
        }
    }
}
