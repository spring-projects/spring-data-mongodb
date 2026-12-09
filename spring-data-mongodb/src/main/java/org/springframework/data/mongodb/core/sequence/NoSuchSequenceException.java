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
 * Exception indicating the absence of a specific sequence.
 *
 * @author Christoph Strobl
 * @since 5.3
 * @see MongoSequenceManager.SequenceManagerConfigurationAdapter#declaredOnly(boolean)
 */
public class NoSuchSequenceException extends InvalidDataAccessApiUsageException {

	private final String sequenceName;

	/**
	 * @param sequenceName the name that was asked for, must not be {@literal null}.
	 */
	public NoSuchSequenceException(String sequenceName) {
		this(sequenceName, "Unknown Sequence [%s]".formatted(sequenceName));
	}

	/**
	 * @param sequenceName the name that was asked for, must not be {@literal null}.
	 * @param message the detail message.
	 */
	public NoSuchSequenceException(String sequenceName, String message) {

		super(message);
		this.sequenceName = sequenceName;
	}

	public String getSequenceName() {
		return sequenceName;
	}
}
