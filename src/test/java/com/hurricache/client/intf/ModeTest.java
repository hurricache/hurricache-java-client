package com.hurricache.client.intf;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class ModeTest {

    @Test
    void allModesExist() {
        assertEquals(4, Mode.values().length);
        assertSame(Mode.MASTER, Mode.valueOf("MASTER"));
        assertSame(Mode.MASTER_THAN_BACKUP, Mode.valueOf("MASTER_THAN_BACKUP"));
        assertSame(Mode.BACKUP, Mode.valueOf("BACKUP"));
        assertSame(Mode.LB_SMART, Mode.valueOf("LB_SMART"));
    }
}
