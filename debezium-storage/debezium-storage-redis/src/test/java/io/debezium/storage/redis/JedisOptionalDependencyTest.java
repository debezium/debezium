/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.storage.redis;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.InvocationTargetException;
import java.util.Map;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import io.debezium.config.Configuration;

/**
 * A deployment that selects the Lettuce client, such as a Spring Boot application that already uses Lettuce,
 * may exclude the Jedis artifact. The Lettuce path therefore must not load any Jedis type, which is checked
 * here by running it in a class loader that cannot see Jedis.
 */
public class JedisOptionalDependencyTest {

    private static final String JEDIS_PACKAGE = "redis.clients.";
    private static final String MODULE_PACKAGE = "io.debezium.storage.redis.";

    @Test
    @DisplayName("the Lettuce client can be created without Jedis on the classpath")
    public void lettucePathShouldNotNeedJedis() throws Exception {
        final ClassLoader withoutJedis = new JedisHidingClassLoader();
        final Class<?> configClass = withoutJedis.loadClass(MODULE_PACKAGE + "offset.RedisOffsetBackingStoreConfig");
        final Class<?> commonConfigClass = withoutJedis.loadClass(MODULE_PACKAGE + "RedisCommonConfig");
        final Class<?> connectionClass = withoutJedis.loadClass(MODULE_PACKAGE + "RedisConnection");

        // Port 1 is deliberately unreachable: getting as far as the connection attempt proves that every
        // class on the way was loaded without Jedis, and the attempt fails fast with a refused connection.
        final Object config = configClass.getConstructor(Configuration.class).newInstance(Configuration.from(Map.of(
                "offset.storage.redis.address", "127.0.0.1:1",
                "offset.storage.redis.client.library", RedisClientLibrary.LETTUCE.getValue())));
        final Object connection = connectionClass.getMethod("getInstance", commonConfigClass).invoke(null, config);

        final InvocationTargetException thrown = assertThrows(InvocationTargetException.class,
                () -> connectionClass.getMethod("getRedisClient", String.class, boolean.class, long.class, boolean.class, long.class)
                        .invoke(connection, RedisConnection.DEBEZIUM_OFFSETS_CLIENT_NAME, false, 0L, false, 0L));

        // A NoClassDefFoundError for a Jedis type would surface here instead of the connection failure.
        assertEquals(RedisClientConnectionException.class.getName(), thrown.getCause().getClass().getName(),
                "expected the refused connection to be reported, but got: " + thrown.getCause());
    }

    /**
     * Hides Jedis and defines this module's classes itself, so that they resolve their own references
     * through this loader rather than through the test class path, which does contain Jedis.
     */
    private static final class JedisHidingClassLoader extends ClassLoader {

        private JedisHidingClassLoader() {
            super(JedisOptionalDependencyTest.class.getClassLoader());
        }

        @Override
        protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            if (name.startsWith(JEDIS_PACKAGE)) {
                throw new ClassNotFoundException(name);
            }
            if (!name.startsWith(MODULE_PACKAGE)) {
                return super.loadClass(name, resolve);
            }
            synchronized (getClassLoadingLock(name)) {
                Class<?> loaded = findLoadedClass(name);
                if (loaded == null) {
                    loaded = defineModuleClass(name);
                }
                if (resolve) {
                    resolveClass(loaded);
                }
                return loaded;
            }
        }

        private Class<?> defineModuleClass(String name) throws ClassNotFoundException {
            try (InputStream in = getParent().getResourceAsStream(name.replace('.', '/') + ".class")) {
                if (in == null) {
                    throw new ClassNotFoundException(name);
                }
                final byte[] bytes = in.readAllBytes();
                return defineClass(name, bytes, 0, bytes.length);
            }
            catch (IOException e) {
                throw new ClassNotFoundException(name, e);
            }
        }
    }
}
