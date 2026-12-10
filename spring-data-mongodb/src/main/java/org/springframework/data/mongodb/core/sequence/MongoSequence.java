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

import org.springframework.util.CollectionUtils;

import java.util.List;
import java.util.function.Function;

/**
 * A MongoDB server backed sequence handing out monotonically increasing numbers.
 * <p>
 * A {@link MongoSequence} can be obtained from {@link MongoSequences}.
 *
 * @author Jeongkyun An
 * @author Christoph Strobl
 * @since 5.3
 * @see MongoSequences
 */
public interface MongoSequence {

	/**
	 * Upper limit for {@link #nextValues(int)}.
	 */
	int MAX_BATCH_SIZE = 128;

	/**
	 * @return the name identifying this sequence, never {@literal null}.
	 */
	String getName();

	/**
	 * Get the next value, eventually creating the sequence on first use.
	 *
	 * @return the next value, never {@literal null}.
	 * @throws ArithmeticException if &gt; {@link Long#MAX_VALUE}.
	 */
	default Long nextValue() {
		return CollectionUtils.firstElement(nextValues(1));
	}

	/**
	 * Get the next {@code n} values in one round trip, eventually creating the sequence on first use.
	 *
	 * @param n number of values to obtain, at most {@link #MAX_BATCH_SIZE}.
	 * @return the obtained values, never {@literal null}.
	 * @throws ArithmeticException if any value &gt; {@link Long#MAX_VALUE}.
	 */
	List<Long> nextValues(int n);

	/**
	 * @param mappingFunction must not be {@literal null}.
	 * @return the mapped {@link #nextValue()}.
	 */
	default <T> T nextMapped(Function<Long, T> mappingFunction) {
		return mappingFunction.apply(nextValue());
	}

	/**
	 * <pre class="code">
	 * sequence.nextFormatted("INV-%05d"); // INV-00042
	 * </pre>
	 *
	 * @param pattern must not be {@literal null}.
	 * @return the formatted value, never {@literal null}.
	 * @see #nextMapped(Function)
	 */
	default String nextFormatted(String pattern) {
		return nextMapped(pattern::formatted);
	}
}
