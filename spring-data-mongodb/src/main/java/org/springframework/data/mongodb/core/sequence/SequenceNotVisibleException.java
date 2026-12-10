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

import org.springframework.dao.ConcurrencyFailureException;

/**
 * Thrown when a transactional sequence was created after the ongoing transaction started, so the transaction cannot see
 * it. Retrying the transaction resolves it.
 *
 * @author Christoph Strobl
 * @since 5.3
 * @see SequenceConfiguration#isTransactional()
 */
public class SequenceNotVisibleException extends ConcurrencyFailureException {

	private final String sequenceName;

	/**
	 * @param sequenceName the sequence that is not visible, must not be {@literal null}.
	 */
	public SequenceNotVisibleException(String sequenceName) {

		super("Sequence [%s] was created after the ongoing transaction started; retry the transaction"
				.formatted(sequenceName));
		this.sequenceName = sequenceName;
	}

	public String getSequenceName() {
		return sequenceName;
	}
}
