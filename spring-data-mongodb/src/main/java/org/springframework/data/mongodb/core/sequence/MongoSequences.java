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

/**
 * Entry point to obtain a {@link MongoSequence sequence} by its name.
 *
 * <pre class="code">
 * long orderId = sequences.sequence("orders").nextValue();
 * </pre>
 *
 * @author Jeongkyun An
 * @author Christoph Strobl
 * @since 5.3
 * @see MongoSequenceManager
 * @see <a href="https://github.com/spring-projects/spring-data-mongodb/issues/4823">GH-4823</a>
 */
public interface MongoSequences {

	/**
	 * Obtain the sequence with the given name.
	 *
	 * @param name must not be {@literal null} nor blank.
	 * @return the sequence, never {@literal null}.
	 * @throws NoSuchSequenceException if no such sequence is available.
	 */
	MongoSequence sequence(String name);
}
