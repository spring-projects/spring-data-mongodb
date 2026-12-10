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

import java.util.function.Consumer;

import org.springframework.data.mongodb.core.sequence.SequenceConfiguration.SequenceConfigurationAdapter;
import org.springframework.util.Assert;
import org.springframework.util.StringUtils;

/**
 * A sequence name paired with the {@link SequenceConfiguration} it counts by.
 * <p>
 * Definitions are fully specified and self-contained: nothing merges into them later, so what a definition says is what
 * the sequence does. Declare them where a {@link MongoSequences} instance is assembled.
 * <p>
 * Instances are immutable.
 *
 * @author Jeongkyun An
 * @author Christoph Strobl
 * @since 5.3
 * @see SequenceConfiguration
 */
public class SequenceDefinition {

	/**
	 * Upper bound on a sequence name. A name becomes the {@code _id} of the sequence document, and an oversized one fails
	 * on the server with an index key error rather than anything a caller can act on.
	 */
	public static final int MAX_NAME_LENGTH = 256;

	private final String name;
	private final SequenceConfiguration configuration;

	/**
	 * @param name must not be {@literal null} or empty and at most {@link #MAX_NAME_LENGTH} characters.
	 * @param configuration must not be {@literal null}.
	 */
	SequenceDefinition(String name, SequenceConfiguration configuration) {

		Assert.isTrue(StringUtils.hasText(name) && name.length() <= MAX_NAME_LENGTH,
				() -> "Sequence name must not be null and at most [%d] characters".formatted(MAX_NAME_LENGTH));
		Assert.notNull(configuration, "SequenceConfiguration must not be null");

		this.name = name;
		this.configuration = configuration;
	}

	/**
	 * A sequence with the given name, departing from the defaults in the ways the customizer says.
	 *
	 * <pre class="code">
	 * SequenceDefinition.sequence("invoices", it -&gt; it.startWith(1000).increment(10));
	 * </pre>
	 *
	 * @param name must not be {@literal null} or empty.
	 * @param customizer must not be {@literal null}.
	 * @return new instance of {@link SequenceDefinition}, never {@literal null}.
	 */
	public static SequenceDefinition sequence(String name, Consumer<SequenceConfigurationAdapter> customizer) {
		return sequence(name, SequenceConfiguration.defaultConfiguration(), customizer);
	}

	/**
	 * A sequence with the given name, counting the way the configuration says.
	 *
	 * @param name must not be {@literal null} or empty.
	 * @param configuration must not be {@literal null}.
	 * @return new instance of {@link SequenceDefinition}, never {@literal null}.
	 */
	public static SequenceDefinition sequence(String name, SequenceConfiguration configuration) {
		return new SequenceDefinition(name, configuration);
	}

	/**
	 * A sequence with the given name, departing from the given configuration in the ways the customizer says. The
	 * configuration it departs from is left alone.
	 *
	 * <pre class="code">
	 * SequenceDefinition.sequence("invoices", shared, it -&gt; it.startWith(1000).increment(10));
	 * </pre>
	 *
	 * @param name must not be {@literal null} or empty.
	 * @param configuration must not be {@literal null}.
	 * @param customizer must not be {@literal null}.
	 * @return new instance of {@link SequenceDefinition}, never {@literal null}.
	 */
	static SequenceDefinition sequence(String name, SequenceConfiguration configuration,
			Consumer<SequenceConfigurationAdapter> customizer) {

		Assert.notNull(configuration, "Configuration must not be null");
		Assert.notNull(customizer, "Customizer must not be null");

		SequenceConfigurationAdapter adapter = new SequenceConfigurationAdapter(configuration);
		customizer.accept(adapter);

		return new SequenceDefinition(name, adapter.build());
	}

	/**
	 * @return the sequence name.
	 */
	public String getName() {
		return name;
	}

	/**
	 * @return the configuration. Never {@literal null}.
	 */
	public SequenceConfiguration getConfiguration() {
		return configuration;
	}

	@Override
	public String toString() {
		return "SequenceDefinition[%s, %s]".formatted(name, configuration);
	}
}
