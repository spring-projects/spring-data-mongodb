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

import org.bson.Document;

/**
 * Command abstraction to be run by a {@link SequenceExecutor} for interacting with a MongoDB server side sequence.
 *
 * @author Christoph Strobl
 * @since 5.3
 */
interface SequenceRequest {

	/**
	 * @return never {@literal null}.
	 */
	SequenceRequestType type();

	/**
	 * @return the sequence the request is for, never {@literal null}.
	 */
	SequenceDefinition definition();

	/**
	 * @return the filter to select the server side sequence document, never {@literal null}.
	 */
	Document filter();

	/**
	 * What a {@link SequenceRequest} does to the sequence document, and with it which command a {@link SequenceExecutor}
	 * runs and whether that command may join an ongoing transaction.
	 *
	 * @author Christoph Strobl
	 * @since 5.3
	 */
	enum SequenceRequestType {

		/**
		 * Upsert creating the sequence if it does not exist yet, reading back the stored counting rules. Stays outside any
		 * transaction, so that a rollback cannot take away a sequence other callers already rely on.
		 */
		ENSURE(false),

		/**
		 * Update handing out values, reading back what the projection asks for. Never creates the sequence.
		 */
		ADVANCE(true),

		/**
		 * Plain read of the sequence document.
		 */
		READ(true),

		/**
		 * Plain read of the sequence document from outside any ongoing transaction, even if the sequence takes part in one.
		 */
		READ_OUTSIDE_TRANSACTION(false),

		/**
		 * Plain update of an existing sequence document, creating nothing.
		 */
		UPDATE(true);

		private final boolean mayJoinTransaction;

		SequenceRequestType(boolean mayJoinTransaction) {
			this.mayJoinTransaction = mayJoinTransaction;
		}

		/**
		 * @return {@literal false} for requests that must stay outside any transaction, whatever the sequence asked for.
		 * @see SequenceConfiguration#isTransactional()
		 */
		boolean mayJoinTransaction() {
			return mayJoinTransaction;
		}
	}
}
