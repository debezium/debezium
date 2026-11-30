/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.schemagenerator.source;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.debezium.config.Field;
import io.debezium.metadata.ComponentDescriptor;
import io.debezium.metadata.ComponentMetadata;
import io.debezium.metadata.ComponentMetadataProvider;

/**
 * Tests for {@link DebeziumComponentSource}.
 */
class DebeziumComponentSourceTest {

    @Test
    void shouldReturnNonNullListWhenDiscovering() {

        DebeziumComponentSource source = new DebeziumComponentSource(null);

        List<ComponentMetadata> components = source.discoverComponents();

        assertThat(components).isNotNull();
    }

    @Test
    void shouldReturnDebeziumComponentsName() {

        DebeziumComponentSource source = new DebeziumComponentSource(null);

        String name = source.getName();

        assertThat(name).isEqualTo("Debezium Components");
    }

    @Test
    void shouldImplementComponentSourceInterface() {

        DebeziumComponentSource source = new DebeziumComponentSource(null);

        assertThat(source).isInstanceOf(ComponentSource.class);
    }

    @Test
    void shouldDiscoverProjectComponentsWhenPathContainsSpaces(@TempDir Path tempDir) throws Exception {

        final Path classesDir = createProviderClassesDirectory(tempDir.resolve("path with spaces"));
        final ClassLoader originalClassLoader = Thread.currentThread().getContextClassLoader();

        try (var classLoader = new ProviderClassLoader(classesDir, originalClassLoader)) {
            Thread.currentThread().setContextClassLoader(classLoader);

            final List<ComponentMetadata> components = new DebeziumComponentSource(classesDir).discoverComponents();

            assertThat(components).hasSize(1);
            assertThat(components.get(0)).isInstanceOf(TestComponent.class);
        }
        finally {
            Thread.currentThread().setContextClassLoader(originalClassLoader);
        }
    }

    private static Path createProviderClassesDirectory(Path directory) throws IOException {
        final String classFileName = TestProvider.class.getName().replace('.', '/') + ".class";
        final Path classFile = directory.resolve(classFileName);
        Files.createDirectories(classFile.getParent());
        try (InputStream classBytes = TestProvider.class.getClassLoader().getResourceAsStream(classFileName)) {
            Files.copy(classBytes, classFile);
        }

        final Path serviceFile = directory.resolve("META-INF/services/" + ComponentMetadataProvider.class.getName());
        Files.createDirectories(serviceFile.getParent());
        Files.writeString(serviceFile, TestProvider.class.getName());
        return directory;
    }

    /**
     * Loads {@link TestProvider} from the given directory rather than from the test classpath, so that its
     * code source is that directory. All other classes are delegated to the parent.
     */
    private static class ProviderClassLoader extends URLClassLoader {

        ProviderClassLoader(Path directory, ClassLoader parent) throws IOException {
            super(new URL[]{ directory.toUri().toURL() }, parent);
        }

        @Override
        protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            synchronized (getClassLoadingLock(name)) {
                if (!name.equals(TestProvider.class.getName())) {
                    return super.loadClass(name, resolve);
                }
                final Class<?> loadedClass = findLoadedClass(name);
                return loadedClass != null ? loadedClass : findClass(name);
            }
        }
    }

    public static class TestProvider implements ComponentMetadataProvider {

        @Override
        public List<ComponentMetadata> getConnectorMetadata() {
            return List.of(new TestComponent());
        }
    }

    public static class TestComponent implements ComponentMetadata {

        @Override
        public ComponentDescriptor getComponentDescriptor() {
            return null;
        }

        @Override
        public Field.Set getComponentFields() {
            return Field.setOf();
        }
    }
}
