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

import org.jspecify.annotations.Nullable;

/**
 * Runs the {@link SequenceRequest requests} a sequence is made of.
 *
 * @author Jeongkyun An
 * @author Christoph Strobl
 * @since 5.3
 * @see DefaultSequenceExecutor
 */
interface SequenceExecutor {

	/**
	 * Run the given request and return what it read back.
	 *
	 * @param request must not be {@literal null}.
	 * @return the document the request read back, or {@literal null} if it matched none. A
	 *         {@link SequenceRequest.SequenceRequestType#UPDATE} reads nothing back and answers with an empty document if
	 *         it changed one.
	 */
	@Nullable
	SequenceResponse execute(SequenceRequest request);
}
