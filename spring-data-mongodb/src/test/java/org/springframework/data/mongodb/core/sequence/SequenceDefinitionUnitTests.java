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

import org.junit.jupiter.api.Test;

/**
 * Unit tests for {@link SequenceDefinition} and {@link SequenceConfiguration}.
 *
 * @author Jeongkyun An
 * @author Christoph Strobl
 */
class SequenceDefinitionUnitTests {

	@Test // GH-4823
	void shouldStartAtOneInTheDefaultCollection() {

		SequenceDefinition definition = SequenceDefinition.sequence("orders", SequenceConfiguration.defaultConfiguration());

		assertThat(definition.getName()).isEqualTo("orders");
		assertThat(definition.getConfiguration().getDatabaseName()).isNull();
		assertThat(definition.getConfiguration().getCollectionName())
				.isEqualTo(SequenceConfiguration.DEFAULT_COLLECTION_NAME);
		assertThat(definition.getConfiguration().getValueField()).isEqualTo("value");
		assertThat(definition.getConfiguration().getStartValue()).isOne();
		assertThat(definition.getConfiguration().getIncrement()).isOne();
		assertThat(definition.getConfiguration().isTransactional()).isFalse();
	}

	@Test // GH-4823
	void shouldCarryBuilderSettings() {

		SequenceDefinition definition = SequenceDefinition.sequence("orders", it -> it.database("counters")
				.collection("__seq").valueField("seq").startWith(100).incrementBy(5).transactional(true));

		assertThat(definition.getConfiguration().getDatabaseName()).isEqualTo("counters");
		assertThat(definition.getConfiguration().getCollectionName()).isEqualTo("__seq");
		assertThat(definition.getConfiguration().getValueField()).isEqualTo("seq");
		assertThat(definition.getConfiguration().getStartValue()).isEqualTo(100);
		assertThat(definition.getConfiguration().getIncrement()).isEqualTo(5);
		assertThat(definition.getConfiguration().isTransactional()).isTrue();
	}

	@Test // GH-4823
	void sequenceShouldDepartFromTheConfigurationAndLeaveItAlone() {

		SequenceConfiguration source = SequenceConfiguration.configure(it -> it.collection("__seq").incrementBy(5));
		SequenceDefinition definition = SequenceDefinition.sequence("orders", source, it -> it.incrementBy(10));

		assertThat(definition.getConfiguration().getCollectionName()).isEqualTo("__seq");
		assertThat(definition.getConfiguration().getIncrement()).isEqualTo(10);
		assertThat(source.getIncrement()).isEqualTo(5);
		assertThat(SequenceDefinition.sequence("invoices", source).getConfiguration()).isSameAs(source);

		assertThatIllegalArgumentException().isThrownBy(() -> SequenceDefinition.sequence("orders", source, null));
		assertThatIllegalArgumentException().isThrownBy(() -> SequenceDefinition.sequence("orders", null, it -> {}));
	}

	@Test // GH-4823
	void shouldRejectInvalidNames() {

		assertThatIllegalArgumentException()
				.isThrownBy(() -> SequenceDefinition.sequence("", SequenceConfiguration.defaultConfiguration()));
		assertThatIllegalArgumentException()
				.isThrownBy(() -> SequenceDefinition.sequence(" ", SequenceConfiguration.defaultConfiguration()));
		assertThatIllegalArgumentException().isThrownBy(() -> SequenceDefinition
				.sequence("x".repeat(SequenceDefinition.MAX_NAME_LENGTH + 1), SequenceConfiguration.defaultConfiguration()));
		assertThat(SequenceDefinition
				.sequence("x".repeat(SequenceDefinition.MAX_NAME_LENGTH), SequenceConfiguration.defaultConfiguration())
				.getName()).hasSize(SequenceDefinition.MAX_NAME_LENGTH);
	}

	@Test // GH-4823
	void configureShouldCollectTheSettings() {

		SequenceConfiguration configuration = SequenceConfiguration
				.configure(it -> it.collection("__seq").valueField("seq").startWith(100).incrementBy(5).transactional(true));

		assertThat(configuration.getCollectionName()).isEqualTo("__seq");
		assertThat(configuration.getValueField()).isEqualTo("seq");
		assertThat(configuration.getStartValue()).isEqualTo(100);
		assertThat(configuration.getIncrement()).isEqualTo(5);
		assertThat(configuration.isTransactional()).isTrue();

		assertThatIllegalArgumentException().isThrownBy(() -> SequenceConfiguration.configure(null));
	}

	@Test // GH-4823
	void shouldRejectInvalidSettings() {

		SequenceConfiguration.SequenceConfigurationAdapter builder = new SequenceConfiguration.SequenceConfigurationAdapter();

		assertThatIllegalArgumentException().isThrownBy(() -> builder.incrementBy(0));
		assertThatIllegalArgumentException().isThrownBy(() -> builder.incrementBy(-1));
		assertThatIllegalArgumentException().isThrownBy(() -> builder.collection(""));
		assertThatIllegalArgumentException().isThrownBy(() -> builder.database(""));
	}

	@Test // GH-4823
	void shouldRejectValueFieldsThatAreNotPlainOrAreReserved() {

		SequenceConfiguration.SequenceConfigurationAdapter builder = new SequenceConfiguration.SequenceConfigurationAdapter();

		assertThatIllegalArgumentException().isThrownBy(() -> builder.valueField(""));
		assertThatIllegalArgumentException().isThrownBy(() -> builder.valueField("$value"));
		assertThatIllegalArgumentException().isThrownBy(() -> builder.valueField("nested.value"));
		assertThatIllegalArgumentException().isThrownBy(() -> builder.valueField("_id"));
		assertThatIllegalArgumentException().isThrownBy(() -> builder.valueField("_config"));
	}
}
