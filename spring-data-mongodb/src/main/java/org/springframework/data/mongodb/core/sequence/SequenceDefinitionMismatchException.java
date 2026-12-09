/*
 * Copyright 2026-present the original author or authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.springframework.data.mongodb.core.sequence;

import org.springframework.dao.InvalidDataAccessApiUsageException;

/**
 * Thrown when a sequence is stored, or already set up, to count differently than it was declared - typically because
 * its declaration changed after the sequence was created.
 *
 * @author Jeongkyun An
 * @author Christoph Strobl
 * @since 5.3
 * @see MongoSequenceManager#createSequence(SequenceDefinition)
 */
public class SequenceDefinitionMismatchException extends InvalidDataAccessApiUsageException {

	private final String sequenceName;

	/**
	 * @param requested the definition the client asked for, must not be {@literal null}.
	 * @param stored the definition as read back from the sequence document, must not be {@literal null}.
	 */
	public SequenceDefinitionMismatchException(SequenceDefinition requested, SequenceDefinition stored) {

		super(message(requested, stored));
		this.sequenceName = requested.getName();
	}

	public String getSequenceName() {
		return sequenceName;
	}

	static String message(SequenceDefinition requested, SequenceDefinition stored) {
		return "Sequence [%s] counts differently to requested configuration\n[%s] vs. [%s]".formatted(requested.getName(),
				shortDescription(stored.getConfiguration()), shortDescription(requested.getConfiguration()));
	}

	static String shortDescription(SequenceConfiguration cfg) {
		return "start : %s, inc : %s".formatted(cfg.getStartValue(), cfg.getIncrement());
	}
}
