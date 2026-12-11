package com.hurricache.client;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;

import static org.junit.jupiter.api.Assertions.*;

class TlsConfigTest {

    @TempDir
    Path tempDir;

    @Test
    void emptyConfigIsValid() {
        TlsConfig config = TlsConfig.builder().build();
        assertNull(config.getCaFile());
        assertNull(config.getServerName());
    }

    @Test
    void certWithoutKeyIsRejected() throws Exception {
        File cert = Files.createFile(tempDir.resolve("cert.pem")).toFile();
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> TlsConfig.builder().certFile(cert).build());
        assertTrue(e.getMessage().contains("must be set together"));
    }

    @Test
    void keyWithoutCertIsRejected() throws Exception {
        File key = Files.createFile(tempDir.resolve("key.pem")).toFile();
        assertThrows(IllegalArgumentException.class,
                () -> TlsConfig.builder().keyFile(key).build());
    }

    @Test
    void missingCaFileIsRejected() {
        assertThrows(IllegalArgumentException.class,
                () -> TlsConfig.builder().caFile(new File(tempDir.toFile(), "no-such-ca.pem")).build());
    }

    @Test
    void missingCertFileIsRejected() throws Exception {
        File key = Files.createFile(tempDir.resolve("key.pem")).toFile();
        assertThrows(IllegalArgumentException.class,
                () -> TlsConfig.builder()
                        .certFile(new File(tempDir.toFile(), "no-such-cert.pem"))
                        .keyFile(key)
                        .build());
    }

    @Test
    void missingKeyFileIsRejected() throws Exception {
        File cert = Files.createFile(tempDir.resolve("cert.pem")).toFile();
        assertThrows(IllegalArgumentException.class,
                () -> TlsConfig.builder()
                        .certFile(cert)
                        .keyFile(new File(tempDir.toFile(), "no-such-key.pem"))
                        .build());
    }

    @Test
    void stringOverloadsAcceptNull() {
        TlsConfig config = TlsConfig.builder()
                .caFile((String) null)
                .certFile((String) null)
                .keyFile((String) null)
                .build();
        assertNull(config.getCaFile());
    }

    @Test
    void stringOverloadsResolveFiles() throws Exception {
        Path ca = Files.createFile(tempDir.resolve("ca.pem"));
        TlsConfig config = TlsConfig.builder().caFile(ca.toString()).build();
        assertEquals(ca.toFile(), config.getCaFile());
    }

    @Test
    void serverNameIsStored() {
        TlsConfig config = TlsConfig.builder().serverName("hurricache.internal").build();
        assertEquals("hurricache.internal", config.getServerName());
    }

    @Test
    void existingCertAndKeyPassValidation() throws Exception {
        File cert = Files.createFile(tempDir.resolve("cert.pem")).toFile();
        File key = Files.createFile(tempDir.resolve("key.pem")).toFile();
        assertDoesNotThrow(() -> TlsConfig.builder().certFile(cert).keyFile(key).build());
    }

    @Test
    void invalidPemFailsSslContextBuild() throws Exception {
        File cert = tempDir.resolve("cert.pem").toFile();
        File key = tempDir.resolve("key.pem").toFile();
        Files.writeString(cert.toPath(), "not a pem");
        Files.writeString(key.toPath(), "not a pem");
        TlsConfig config = TlsConfig.builder().certFile(cert).keyFile(key).build();
        assertThrows(Exception.class, config::buildSslContext);
    }
}
