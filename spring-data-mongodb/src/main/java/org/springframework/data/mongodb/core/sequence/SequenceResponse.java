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

import static org.springframework.data.mongodb.core.sequence.SequenceRequests.*;

import java.util.ArrayList;
import java.util.List;

import org.bson.Document;
import org.jspecify.annotations.Nullable;
import org.springframework.dao.InvalidDataAccessResourceUsageException;
import org.springframework.util.Assert;

/**
 * The sequence document, or the part of it a {@link SequenceRequest} read back.
 *
 * @author Christoph Strobl
 * @since 5.3
 */
class SequenceResponse {

	private final SequenceDefinition definition;
	private final Document document;

	/**
	 * @param definition the definition of the request that read the document, must not be {@literal null}.
	 * @param document must not be {@literal null}.
	 */
	SequenceResponse(SequenceDefinition definition, Document document) {

		Assert.notNull(definition, "SequenceDefinition must not be null");
		Assert.notNull(document, "Document must not be null");

		this.definition = definition;
		this.document = document;
	}

	/**
	 * @return {@literal true} if the document carries counting rules, which an existing counter document taken over does
	 *         not until it got ensured.
	 */
	boolean hasCountingRules() {
		return document.containsKey(CONFIG_FIELD);
	}

	/**
	 * The definition the sequence counts by: the requested one, with the counting rules as stored. Returns the requested
	 * definition itself if it counts the same way.
	 *
	 * @throws InvalidDataAccessResourceUsageException if the document carries no usable rules.
	 */
	SequenceDefinition storedDefinition() {

		if (!(document.get(CONFIG_FIELD) instanceof Document rules)) {
			throw new InvalidDataAccessResourceUsageException(
					"Sequence '%s' carries no '%s'".formatted(definition.getName(), CONFIG_FIELD));
		}

		if (!(rules.get(VALUE_FIELD_FIELD) instanceof String valueField)
				|| !(rules.get(START_VALUE_FIELD) instanceof Number startValue) || !isValidNumericType(startValue)
				|| !(rules.get(INCREMENT_FIELD) instanceof Number increment) || !isValidNumericType(increment)) {
			throw new InvalidDataAccessResourceUsageException(
					"Sequence '%s' carries incomplete counting rules: %s".formatted(definition.getName(), rules.toJson()));
		}

		SequenceConfiguration configuration = definition.getConfiguration();

		if (valueField.equals(configuration.getValueField()) && startValue.longValue() == configuration.getStartValue()
				&& increment.longValue() == configuration.getIncrement()) {
			return definition;
		}

		try {
			return SequenceDefinition.sequence(definition.getName(), configuration,
					it -> it.valueField(valueField).startWith(startValue.longValue()).incrementBy(increment.longValue()));
		} catch (IllegalArgumentException ex) {
			throw new InvalidDataAccessResourceUsageException(
					"Sequence '%s' carries unusable counting rules: %s".formatted(definition.getName(), rules.toJson()), ex);
		}
	}

	/**
	 * The value an advance left, kept in the value field of the definition it advanced by.
	 *
	 * @throws InvalidDataAccessResourceUsageException if there is no integer value.
	 */
	long value() {

		Long value = valueIn(definition);

		if (value == null) {
			throw new InvalidDataAccessResourceUsageException("Sequence '%s' does not hold a '%s'"
					.formatted(definition.getName(), definition.getConfiguration().getValueField()));
		}

		return value;
	}

	/**
	 * The block of {@code count} values an advance consumed, counted back from where the sequence ended up by the step it
	 * actually took - the stored increment, which need not be the one the client asked for.
	 */
	List<Long> values(int count) {

		long last = value();
		long step = storedDefinition().getConfiguration().getIncrement();
		long value = Math.subtractExact(last, Math.multiplyExact(count - 1L, step));

		List<Long> values = new ArrayList<>(count);

		for (int i = 0; i < count; i++) {

			values.add(value);

			if (i < count - 1) {
				value = Math.addExact(value, step);
			}
		}

		return List.copyOf(values);
	}

	/**
	 * The value as stored, kept in the value field the stored counting rules name.
	 *
	 * @return the value, or {@literal null} if the sequence has not handed out a value yet.
	 * @throws InvalidDataAccessResourceUsageException if the rules are unusable or the value is not an integer.
	 */
	@Nullable
	Long currentValue() {
		return valueIn(storedDefinition());
	}

	private @Nullable Long valueIn(SequenceDefinition definition) {

		String valueField = definition.getConfiguration().getValueField();
		Object value = document.get(valueField);

		if (value == null) {
			return null;
		}

		if (!isValidNumericType(value)) {
			throw new InvalidDataAccessResourceUsageException("Sequence '%s' does not hold an integer '%s' but a %s"
					.formatted(definition.getName(), valueField, value.getClass().getSimpleName()));
		}

		return ((Number) value).longValue();
	}

	/**
	 * Only integer types count exactly: the server adds a double as a double, rounding once past 2^53.
	 */
	private static boolean isValidNumericType(@Nullable Object value) {
		return value instanceof Integer || value instanceof Long;
	}

	@Override
	public String toString() {
		return "SequenceResponse[%s, %s]".formatted(definition.getName(), document.toJson());
	}
}
