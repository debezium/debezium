/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.ai.decision.http;

import io.debezium.ai.decision.api.DecisionException;
import io.debezium.ai.decision.api.DecisionRequest;

/**
 * Converts a {@link DecisionRequest} to the JSON body of a provider specific HTTP request.
 *
 * @author Jiri Pechanec
 */
public interface RequestBodyMapper {

    /**
     * @throws DecisionException if the request cannot be represented in the provider wire format
     */
    String toJson(DecisionRequest request) throws DecisionException;
}
