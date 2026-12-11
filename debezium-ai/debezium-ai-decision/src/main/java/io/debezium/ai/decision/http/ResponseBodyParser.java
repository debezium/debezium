/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package io.debezium.ai.decision.http;

import java.util.List;

import io.debezium.ai.decision.api.DecisionException;
import io.debezium.ai.decision.api.DecisionResponse;
import io.debezium.ai.decision.api.Question;

/**
 * Converts the JSON body of a successful provider specific HTTP response to a {@link DecisionResponse}.
 *
 * @author Jiri Pechanec
 */
public interface ResponseBodyParser {

    /**
     * @throws DecisionException if the body is not a valid answer to the questions
     */
    DecisionResponse parse(String body, List<Question> questions) throws DecisionException;
}
