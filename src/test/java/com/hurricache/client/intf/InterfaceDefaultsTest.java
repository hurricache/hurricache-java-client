package com.hurricache.client.intf;

import com.hurricache.grpc.ContainerType;
import com.hurricache.grpc.LockType;
import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Verifies that default methods of the wide client interfaces actually
 * delegate to the abstract methods instead of getting lost: every default
 * is invoked on a recording proxy, and at least one abstract interface
 * call must be observed for each of them.
 */
class InterfaceDefaultsTest {

    private static final List<Class<?>> INTERFACES = List.of(
            HurriCacheClientInterfaceCommon.class,
            HurriCacheClientRaw.class,
            HurriCacheClientHashMap.class,
            HurriCacheClientSet.class,
            HurriCacheClientSortedSet.class,
            HurriCacheClientSortedMap.class,
            HurriCacheClientList.class,
            HurriCacheClientVector.class,
            HurriCacheClientQueue.class,
            HurriCacheClientMapBased.class,
            HurriCacheClientDequeBased.class,
            HurriCacheClientRandomAccessContainers.class,
            HurriCacheClientWeightBasedContainers.class,
            HurriCacheClientAtomics.class
    );

    /** Records abstract invocations; executes default bodies via invokeDefault. */
    private static final class RecordingHandler implements InvocationHandler {
        final AtomicInteger abstractCalls = new AtomicInteger();

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
            if (method.isDefault()) {
                return InvocationHandler.invokeDefault(proxy, method, args);
            }
            if (method.getDeclaringClass() == Object.class) {
                return method.invoke(this, args);
            }
            abstractCalls.incrementAndGet();
            return stubReturn(method.getReturnType());
        }

        private static Object stubReturn(Class<?> type) {
            if (type == void.class) return null;
            if (CompletableFuture.class.isAssignableFrom(type)) {
                return CompletableFuture.completedFuture(null);
            }
            if (type == int.class) return 1;
            if (type == long.class) return 1L;
            if (type == boolean.class) return false;
            if (Duration.class.isAssignableFrom(type)) return Duration.ofSeconds(30);
            if (type == byte[].class) return new byte[]{1};
            if (String.class.isAssignableFrom(type)) return "127.0.0.1:1";
            return null;
        }
    }

    private static Object dummyArg(Class<?> type) {
        if (type == byte[].class) return new byte[]{1};
        if (type == String.class) return "k";
        if (type == int.class) return 1;
        if (type == long.class) return 1L;
        if (type == double.class) return 1.0;
        if (type == boolean.class) return true;
        if (Duration.class.isAssignableFrom(type)) return Duration.ofSeconds(1);
        if (List.class.isAssignableFrom(type)) return List.of();
        if (Map.class.isAssignableFrom(type)) return Map.of();
        if (Variant.class.isAssignableFrom(type)) return Variant.ofLong(1);
        if (OrderedVariant.class.isAssignableFrom(type)) return OrderedVariant.of(Variant.ofLong(1), 1L);
        if (OrderedPayload.class.isAssignableFrom(type)) return OrderedPayload.of(1L, new byte[]{1});
        if (Payload.class.isAssignableFrom(type)) return Payload.of(new byte[]{1});
        if (KeyHintData.class.isAssignableFrom(type)) return KeyHintData.of(1, 2);
        if (LockType.class.isAssignableFrom(type)) return LockType.WRITE_LOCK;
        if (ContainerType.class.isAssignableFrom(type)) return ContainerType.VECTOR;
        if (Mode.class.isAssignableFrom(type)) return Mode.MASTER;
        return null;
    }

    /** Pure defaults that compute locally and intentionally delegate nowhere. */
    private static final java.util.Set<String> PURE_DEFAULTS = java.util.Set.of(
            "serializeKey", "getDefaultTtl", "getDefaultCompressionThreshold"
    );

    @Test
    void everyDefaultMethodDelegates() {
        int tested = 0;
        for (Class<?> iface : INTERFACES) {
            RecordingHandler handler = new RecordingHandler();
            Object proxy = Proxy.newProxyInstance(getClass().getClassLoader(),
                    new Class<?>[]{iface}, handler);
            for (Method method : iface.getMethods()) {
                if (!method.isDefault() || Modifier.isStatic(method.getModifiers())) {
                    continue;
                }
                Object[] args = new Object[method.getParameterCount()];
                Class<?>[] types = method.getParameterTypes();
                for (int i = 0; i < types.length; i++) {
                    args[i] = dummyArg(types[i]);
                }
                handler.abstractCalls.set(0);
                String id = iface.getSimpleName() + "." + method.getName();
                assertDoesNotThrow(() -> {
                    try {
                        return method.invoke(proxy, args);
                    } catch (java.lang.reflect.InvocationTargetException e) {
                        throw e.getCause();
                    }
                }, id + java.util.Arrays.toString(types));
                assertTrue(handler.abstractCalls.get() > 0 || PURE_DEFAULTS.contains(method.getName()),
                        id + " did not delegate to any abstract method");
                tested++;
            }
        }
        assertTrue(tested > 500, "expected hundreds of default methods, got " + tested);
        System.out.println("Default methods verified: " + tested);
    }
}
