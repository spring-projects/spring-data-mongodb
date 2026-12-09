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

import static org.assertj.core.api.Assertions.*;
import static org.springframework.data.mongodb.core.sequence.DefaultMongoSequenceUnitTests.*;

import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.springframework.dao.InvalidDataAccessResourceUsageException;

/**
 * Unit tests for {@link SequenceResponse}.
 *
 * @author Christoph Strobl
 */
class SequenceResponseUnitTests {

	private static final SequenceDefinition ORDERS = SequenceDefinition.sequence("orders",
			it -> it.startWith(100).incrementBy(5));

	@Test // GH-4823
	void shouldCountByTheStoredRules() {

		SequenceDefinition stored = response(stored("seq", 1, 10)).storedDefinition();

		assertThat(stored.getConfiguration().getValueField()).isEqualTo("seq");
		assertThat(stored.getConfiguration().getStartValue()).isOne();
		assertThat(stored.getConfiguration().getIncrement()).isEqualTo(10);
		assertThat(stored.getConfiguration().getCollectionName()).isEqualTo(ORDERS.getConfiguration().getCollectionName());
		assertThat(response(stored(100, 5)).storedDefinition()).isSameAs(ORDERS);
	}

	@Test // GH-4823
	void shouldTellWhetherTheDocumentCarriesCountingRules() {

		assertThat(response(stored(100, 5)).hasCountingRules()).isTrue();
		assertThat(response(new Document("value", 41L)).hasCountingRules()).isFalse();
	}

	@Test // GH-4823
	void shouldRejectStoredRulesTheConfigurationCannotTakeOn() {

		SequenceDefinition definition = SequenceDefinition.sequence("orders", SequenceConfiguration.defaultConfiguration());

		assertThatExceptionOfType(InvalidDataAccessResourceUsageException.class)
				.isThrownBy(() -> new SequenceResponse(definition, stored("nested.value", 1, 1)).storedDefinition())
				.withCauseInstanceOf(IllegalArgumentException.class);
	}

	@Test // GH-4823
	void shouldRejectUnusableStoredRules() {

		for (String document : new String[] { "{}", "{ _config : {} }", "{ _config : { startValue : 1 } }",
				"{ _config : { valueField : 'value', startValue : 1, increment : 'one' } }",
				"{ _config : { startValue : 1, increment : 1 } }",
				"{ _config : { valueField : 1, startValue : 1, increment : 1 } }",
				"{ _config : { valueField : 'value', startValue : 1, increment : 0 } }" }) {

			assertThatExceptionOfType(InvalidDataAccessResourceUsageException.class)
					.isThrownBy(() -> response(Document.parse(document)).storedDefinition());
		}

		for (String field : new String[] { "$value", "a.b", "_id", "_config", "" }) {
			assertThatExceptionOfType(InvalidDataAccessResourceUsageException.class)
					.isThrownBy(() -> response(stored(field, 1, 1)).storedDefinition());
		}
	}

	@Test // GH-4823
	void shouldRejectStoredRulesThatAreNotIntegers() {

		for (String rules : new String[] { "{ valueField : 'value', startValue : 1.0, increment : 1 }",
				"{ valueField : 'value', startValue : 1, increment : 1.5 }",
				"{ valueField : 'value', startValue : 1, increment : NumberDecimal('1') }" }) {

			assertThatExceptionOfType(InvalidDataAccessResourceUsageException.class)
					.isThrownBy(() -> response(new Document("_config", Document.parse(rules))).storedDefinition());
		}
	}

	@Test // GH-4823
	void shouldReadOnlyIntegerValues() {

		assertThat(response(new Document("value", 7)).value()).isEqualTo(7L);
		assertThat(response(new Document("value", 7L)).value()).isEqualTo(7L);
		assertThat(response(stored(100, 5)).currentValue()).isNull();

		assertThatExceptionOfType(InvalidDataAccessResourceUsageException.class)
				.isThrownBy(() -> response(new Document()).value());
		assertThatExceptionOfType(InvalidDataAccessResourceUsageException.class)
				.isThrownBy(() -> response(new Document("value", "seven")).value());
		assertThatExceptionOfType(InvalidDataAccessResourceUsageException.class)
				.isThrownBy(() -> response(stored(100, 5).append("value", 7D)).currentValue());
	}

	@Test // GH-4823
	void currentValueShouldReadTheStoredValueField() {

		SequenceResponse response = response(stored("seq", 1, 1).append("seq", 41L));

		assertThat(response.currentValue()).isEqualTo(41L);
		assertThatExceptionOfType(InvalidDataAccessResourceUsageException.class).isThrownBy(response::value);
	}

	@Test // GH-4823
	void shouldCountABlockBackByTheStoredIncrement() {

		SequenceResponse updated = response(stored(100, 10).append("value", 130L));

		assertThat(updated.values(3)).containsExactly(110L, 120L, 130L);
		assertThat(updated.values(1)).containsExactly(130L);
	}

	private static SequenceResponse response(Document document) {
		return new SequenceResponse(ORDERS, document);
	}
}
