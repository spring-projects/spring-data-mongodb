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

import org.jspecify.annotations.Nullable;
import org.springframework.util.Assert;

/**
 * Configuration of a {@link MongoSequence}.
 *
 * @author Christoph Strobl
 * @author Jeongkyun An
 * @since 5.3
 * @see SequenceDefinition
 */
public class SequenceConfiguration {

	static final String DEFAULT_COLLECTION_NAME = "__sequences";
	static final String DEFAULT_VALUE_FIELD = "value";

	private static final SequenceConfiguration DEFAULTS = new SequenceConfigurationAdapter().build();

	private final @Nullable String databaseName;
	private final String collectionName;
	private final String valueField;
	private final long startValue;
	private final long increment;
	private final boolean transactional;

	private SequenceConfiguration(SequenceConfigurationAdapter adapter) {

		this.databaseName = adapter.databaseName;
		this.collectionName = adapter.collectionName;
		this.valueField = adapter.valueField;
		this.startValue = adapter.startValue;
		this.increment = adapter.increment;
		this.transactional = adapter.transactional;
	}

	/**
	 * A sequence in the {@code sequences} collection of the database the factory is bound to, holding its value in
	 * {@code value}, starting at one, going up by one, incremented outside any ongoing transaction.
	 *
	 * @return the default configuration, never {@literal null}.
	 */
	public static SequenceConfiguration defaultConfiguration() {
		return DEFAULTS;
	}

	/**
	 * Put together a configuration departing from the defaults in the ways the configurer says.
	 *
	 * @param configurer must not be {@literal null}.
	 * @return new instance of {@link SequenceConfiguration}, never {@literal null}.
	 */
	public static SequenceConfiguration configure(Consumer<SequenceConfigurationAdapter> configurer) {

		Assert.notNull(configurer, "Configurer must not be null");

		SequenceConfigurationAdapter adapter = new SequenceConfigurationAdapter();
		configurer.accept(adapter);

		return adapter.build();
	}

	/**
	 * @return the database holding the sequence, or {@literal null} to use the one the factory is bound to.
	 */
	public @Nullable String getDatabaseName() {
		return databaseName;
	}

	public String getCollectionName() {
		return collectionName;
	}

	/**
	 * @return the field holding the value, never {@literal null}. Stored with the sequence.
	 */
	public String getValueField() {
		return valueField;
	}

	/**
	 * @return the value handed out first. Stored with the sequence.
	 */
	public long getStartValue() {
		return startValue;
	}

	/**
	 * @return the step between values. Stored with the sequence.
	 */
	public long getIncrement() {
		return increment;
	}

	/**
	 * @return {@literal true} if the increment should join an ongoing transaction.
	 */
	public boolean isTransactional() {
		return transactional;
	}

	@Override
	public String toString() {
		return "SequenceConfiguration[%s%s.%s, start %d, increment %d%s]".formatted(
				databaseName != null ? databaseName + "." : "", collectionName, valueField, startValue, increment,
				transactional ? ", transactional" : "");
	}

	/**
	 * Collects the settings a {@link SequenceConfiguration} is cut from.
	 *
	 * @author Christoph Strobl
	 * @author Jeongkyun An
	 * @since 5.3
	 * @see SequenceConfiguration#configure(Consumer)
	 */
	public static class SequenceConfigurationAdapter {

		private @Nullable String databaseName;
		private String collectionName = DEFAULT_COLLECTION_NAME;
		private String valueField = DEFAULT_VALUE_FIELD;
		private long startValue = 1;
		private long increment = 1;
		private boolean transactional;

		SequenceConfigurationAdapter() {}

		SequenceConfigurationAdapter(SequenceConfiguration source) {

			this.databaseName = source.databaseName;
			this.collectionName = source.collectionName;
			this.valueField = source.valueField;
			this.startValue = source.startValue;
			this.increment = source.increment;
			this.transactional = source.transactional;
		}

		/**
		 * The database holding the sequence. Defaults to the one the factory is bound to.
		 *
		 * @param databaseName must not be {@literal null} or empty.
		 */
		public SequenceConfigurationAdapter database(String databaseName) {

			Assert.hasText(databaseName, "Database name must not be null or empty");

			this.databaseName = databaseName;
			return this;
		}

		/**
		 * The collection holding the sequence. Defaults to {@literal sequences}.
		 *
		 * @param collectionName must not be {@literal null} or empty.
		 */
		public SequenceConfigurationAdapter collection(String collectionName) {

			Assert.hasText(collectionName, "Collection name must not be null or empty");

			this.collectionName = collectionName;
			return this;
		}

		/**
		 * The field holding the value. Defaults to {@literal value}.
		 *
		 * @param valueField must be a plain top level field name, not {@code _id} or {@code _config}.
		 */
		public SequenceConfigurationAdapter valueField(String valueField) {

			assertValidValueField(valueField);

			this.valueField = valueField;
			return this;
		}

		/**
		 * The value handed out first. Defaults to {@literal 1}.
		 */
		public SequenceConfigurationAdapter startWith(long startValue) {

			this.startValue = startValue;
			return this;
		}

		/**
		 * The step between values. Defaults to {@literal 1}.
		 *
		 * @param increment must be greater than zero.
		 */
		public SequenceConfigurationAdapter incrementBy(long increment) {

			Assert.isTrue(increment > 0, () -> "Increment must be positive, but was: " + increment);

			this.increment = increment;
			return this;
		}

		/**
		 * Let the increment join an ongoing transaction.
		 *
		 * @see SequenceConfiguration#isTransactional()
		 */
		public SequenceConfigurationAdapter transactional(boolean transactional) {

			this.transactional = transactional;
			return this;
		}

		/**
		 * @return new instance of {@link SequenceConfiguration}, never {@literal null}.
		 */
		SequenceConfiguration build() {
			return new SequenceConfiguration(this);
		}

		static void assertValidValueField(String valueField) {

			assertPlainField(valueField, "Value field");
			Assert.isTrue(!SequenceRequests.ID_FIELD.equals(valueField), "Value field must not be '_id'");
			Assert.isTrue(!SequenceRequests.CONFIG_FIELD.equals(valueField),
					() -> "Value field must not be [%s]".formatted(SequenceRequests.CONFIG_FIELD));
		}

		private static void assertPlainField(String field, String description) {

			Assert.hasText(field, () -> description + " must not be null or empty");
			Assert.isTrue(!field.startsWith("$"), () -> description + " must not start with '$'");
			Assert.isTrue(!field.contains("."), () -> description + " must not contain '.'");
		}
	}
}
