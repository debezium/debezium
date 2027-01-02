/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.ai.embeddings.metadata;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import io.debezium.config.Field;
import io.debezium.metadata.ComponentDescriptor;
import io.debezium.metadata.ComponentMetadata;
import io.debezium.schemagenerator.SchemaGeneratorConfig;
import io.debezium.schemagenerator.SchemaWriter;
import io.debezium.schemagenerator.schema.debezium.DebeziumDescriptorSchema;

class OllamaDescriptorTest {

    @TempDir
    Path outputDirectory;

    @Test
    void shouldSerializeRuntimeClassAndProviderSpecificFilename() throws Exception {
        ComponentMetadata metadata = new ComponentMetadata() {
            @Override
            public ComponentDescriptor getComponentDescriptor() {
                return new ComponentDescriptor(
                        "io.debezium.ai.embeddings.FieldToEmbedding",
                        "Field to Embedding",
                        "Embeddings transformation",
                        "1.0.0");
            }

            @Override
            public Field.Set getComponentFields() {
                return Field.setOf();
            }
        };

        DebeziumDescriptorSchema schema = new DebeziumDescriptorSchema();
        SchemaGeneratorConfig config = new SchemaGeneratorConfig(
                schema,
                outputDirectory,
                true,
                "",
                "Ollama",
                null);

        new SchemaWriter(config).writeSchema(metadata, schema.getSpec(metadata));

        Path descriptorPath = outputDirectory.resolve(
                "transformation/io.debezium.ai.embeddings.FieldToEmbeddingOllama.json");
        assertThat(descriptorPath).exists();

        JsonNode descriptor = new ObjectMapper().readTree(Files.readString(descriptorPath));
        assertThat(descriptor.get("className").asText())
                .isEqualTo("io.debezium.ai.embeddings.FieldToEmbedding");
        assertThat(descriptorPath.getFileName().toString())
                .isEqualTo("io.debezium.ai.embeddings.FieldToEmbeddingOllama.json");
    }
}
