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

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.function.Consumer;
import java.util.stream.LongStream;

import org.bson.Document;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.dao.InvalidDataAccessResourceUsageException;
import org.springframework.data.mongodb.MongoDatabaseFactory;
import org.springframework.data.mongodb.core.sequence.MongoSequenceManager.SequenceManagerConfigurationAdapter;
import org.springframework.data.mongodb.test.util.MongoTestTemplate;
import org.springframework.data.mongodb.test.util.Template;

import com.mongodb.client.MongoCollection;

/**
 * Integration tests for {@link DefaultMongoSequenceManager}.
 *
 * @author Jeongkyun An
 * @author Christoph Strobl
 */
class MongoSequencesIntegrationTests {

	private static final String DEFAULT_COLLECTION = SequenceConfiguration.DEFAULT_COLLECTION_NAME;

	@Template static MongoTestTemplate template;

	@BeforeEach
	void setUp() {
		template.dropCollection(DEFAULT_COLLECTION);
	}

	@Test // GH-4823
	void shouldGenerateSequentialValues() {

		MongoSequence seq = serving("test-seq").sequence("test-seq");

		assertThat(seq.nextValue()).isEqualTo(1L);
		assertThat(seq.nextValue()).isEqualTo(2L);
		assertThat(seq.nextValue()).isEqualTo(3L);
		assertThat(seq.nextValue()).isEqualTo(4L);
		assertThat(seq.nextValue()).isEqualTo(5L);
	}

	@Test // GH-4823
	void shouldReturnSequenceName() {
		assertThat(serving("my-sequence").sequence("my-sequence").getName()).isEqualTo("my-sequence");
	}

	@Test // GH-4823
	void shouldRespectCustomStartValue() {

		MongoSequence seq = declaring("custom-seq", it -> it.startWith(1000)).sequence("custom-seq");

		assertThat(seq.nextValue()).isEqualTo(1000L);
		assertThat(seq.nextValue()).isEqualTo(1001L);
		assertThat(seq.nextValue()).isEqualTo(1002L);
	}

	@Test // GH-4823
	void shouldRespectCustomIncrement() {

		MongoSequence seq = declaring("increment-seq", it -> it.startWith(10).incrementBy(5)).sequence("increment-seq");

		assertThat(seq.nextValue()).isEqualTo(10L);
		assertThat(seq.nextValue()).isEqualTo(15L);
		assertThat(seq.nextValue()).isEqualTo(20L);
		assertThat(seq.nextValue()).isEqualTo(25L);
	}

	@Test // GH-4823
	void retainedHandleShouldKeepWorkingAfterLeavingTheCache() {

		DefaultMongoSequenceManager sequences = DefaultMongoSequenceManager.builder(dbFactory()).declaredOnly(false)
				.managementCacheSize(1).build();
		MongoSequence retained = sequences.sequence("retained");

		assertThat(retained.nextValue()).isEqualTo(1L);

		sequences.sequence("evicting").nextValue();
		MongoSequence fresh = sequences.sequence("retained");

		assertThat(fresh).isNotSameAs(retained);
		assertThat(retained.nextValue()).isEqualTo(2L);
		assertThat(fresh.nextValue()).isEqualTo(3L);
		assertThat(retained.nextValues(2)).containsExactly(4L, 5L);
	}

	@Test // GH-4823
	void shouldMaintainIndependentSequences() {

		MongoSequences sequences = serving("seq-1", "seq-2");
		MongoSequence seq1 = sequences.sequence("seq-1");
		MongoSequence seq2 = sequences.sequence("seq-2");

		assertThat(seq1.nextValue()).isEqualTo(1L);
		assertThat(seq2.nextValue()).isEqualTo(1L);
		assertThat(seq1.nextValue()).isEqualTo(2L);
		assertThat(seq2.nextValue()).isEqualTo(2L);
	}

	@Test // GH-4823
	void shouldPersistAcrossInstances() {

		MongoSequence seq1 = serving("persistent-seq").sequence("persistent-seq");

		assertThat(seq1.nextValue()).isEqualTo(1L);
		assertThat(seq1.nextValue()).isEqualTo(2L);

		MongoSequence seq2 = serving("persistent-seq").sequence("persistent-seq");

		assertThat(seq2.nextValue()).isEqualTo(3L);
		assertThat(seq2.nextValue()).isEqualTo(4L);

		assertThat(seq1.nextValue()).isEqualTo(5L);
		assertThat(seq2.nextValue()).isEqualTo(6L);
	}

	@Test // GH-4823
	void shouldUseCustomCollection() {

		String customCollection = "my-counters";
		template.dropCollection(customCollection);

		MongoSequences sequences = DefaultMongoSequenceManager.builder(dbFactory())
				.sequenceDefaults(it -> it.collection(customCollection)).sequence("test-seq").build();

		assertThat(sequences.sequence("test-seq").nextValue()).isEqualTo(1L);

		Document doc = template.findById("test-seq", Document.class, customCollection);
		assertThat(doc).containsEntry("value", 1L);
		assertThat(template.collectionExists(DEFAULT_COLLECTION)).isFalse();
	}

	@Test // GH-4823
	void shouldStoreCountingRulesWithTheValue() {

		MongoSequence seq = declaring("structure-test", it -> it.startWith(1000).incrementBy(10))
				.sequence("structure-test");

		seq.nextValue();
		seq.nextValue();

		assertThat(stored("structure-test")).isEqualTo(Document.parse("""
				{ _id : 'structure-test',
				  _config : { valueField : 'value', startValue : NumberLong(1000), increment : NumberLong(10) },
				  value : NumberLong(1010) }
				"""));
	}

	@Test // GH-4823
	void shouldHandOutBlocks() {

		MongoSequence seq = declaring("blocks", it -> it.startWith(1000).incrementBy(10)).sequence("blocks");

		assertThat(seq.nextValues(3)).containsExactly(1000L, 1010L, 1020L);
		assertThat(seq.nextValue()).isEqualTo(1030L);
		assertThat(seq.nextValues(2)).containsExactly(1040L, 1050L);
	}

	@Test // GH-4823
	void undeclaredSequenceShouldCountByTheStoredRules() {

		raw().insertOne(Document.parse(
				"{ _id : 'foreign', _config : { valueField : 'counter', startValue : NumberLong(500), increment : NumberLong(5) }, counter : NumberLong(600) }"));

		DefaultMongoSequenceManager sequences = undeclared();
		MongoSequence seq = sequences.sequence("foreign");

		assertThat(seq.nextValue()).isEqualTo(605L);
		assertThat(seq.nextValues(2)).containsExactly(610L, 615L);
		assertThat(sequences.currentValue("foreign")).isEqualTo(615L);
		assertThat(stored("foreign")).containsEntry("counter", 615L).doesNotContainKey("value");

		assertThat(sequences.resetSequence("foreign", 700)).isTrue();
		assertThat(seq.nextValue()).isEqualTo(705L);
	}

	@Test // GH-4823
	void shouldRefuseToCountAValueThatIsNotAnInteger() {

		raw().insertOne(new Document("_id", "inexact").append("value", 41D));

		MongoSequence seq = serving("inexact").sequence("inexact");

		assertThatExceptionOfType(InvalidDataAccessResourceUsageException.class).isThrownBy(seq::nextValue)
				.withMessageContaining("Double");
		assertThat(stored("inexact")).containsEntry("value", 41D);
	}

	@Test // GH-4823
	void shouldTakeOverAnExistingCounterDocument() {

		raw().insertOne(new Document("_id", "legacy").append("seq", 41L).append("owner", "someone"));

		MongoSequence seq = declaring("legacy", it -> it.valueField("seq")).sequence("legacy");

		assertThat(seq.nextValue()).isEqualTo(42L);
		assertThat(stored("legacy")).containsEntry("owner", "someone").containsKey("_config").doesNotContainKey("value");
	}

	@Test // GH-4823
	void shouldRefuseToCountADeclaredSequenceADifferentWay() {

		MongoSequence agreeing = declaring("contested", it -> it.incrementBy(5)).sequence("contested");
		agreeing.nextValue();

		MongoSequence disagreeing = declaring("contested", it -> it.incrementBy(1)).sequence("contested");

		assertThatExceptionOfType(SequenceDefinitionMismatchException.class).isThrownBy(disagreeing::nextValue);
		assertThatExceptionOfType(SequenceDefinitionMismatchException.class)
				.isThrownBy(declaring("contested", it -> it.incrementBy(5).valueField("seq")).sequence("contested")::nextValue);

		// the refused call must not have consumed a value
		assertThat(agreeing.nextValue()).isEqualTo(6L);
	}

	@Test // GH-4823
	void createSequenceShouldNotHandOutAValueTwiceByMovingAServedName() {

		template.dropCollection("elsewhere");

		DefaultMongoSequenceManager sequences = DefaultMongoSequenceManager.builder(dbFactory()).declaredOnly(false)
				.build();
		MongoSequence served = sequences.sequence("orders.id");

		assertThat(served.nextValue()).isOne();

		assertThatIllegalArgumentException().isThrownBy(
				() -> sequences.createSequence(SequenceDefinition.sequence("orders.id", it -> it.collection("elsewhere"))));

		assertThat(sequences.sequence("orders.id").nextValue()).isEqualTo(2L);
		assertThat(served.nextValue()).isEqualTo(3L);
		assertThat(template.collectionExists("elsewhere")).isFalse();
	}

	@Test // GH-4823
	void createSequenceShouldCreateOrVerify() {

		DefaultMongoSequenceManager sequences = serving();
		SequenceDefinition definition = SequenceDefinition.sequence("created", it -> it.startWith(7));

		sequences.createSequence(definition);

		assertThat(stored("created")).containsKey("_config").doesNotContainKey("value");
		assertThat(sequences.currentValue("created")).isNull();

		sequences.createSequence(definition);

		assertThatExceptionOfType(SequenceDefinitionMismatchException.class)
				.isThrownBy(() -> sequences.createSequence(SequenceDefinition.sequence("created", it -> it.startWith(1))));

		assertThat(sequences.sequence("created").nextValue()).isEqualTo(7L);
	}

	@Test // GH-4823
	void shouldReadAndResetWithoutConsuming() {

		DefaultMongoSequenceManager sequences = serving("orders", "missing");
		MongoSequence seq = sequences.sequence("orders");

		seq.nextValue();
		seq.nextValue();

		assertThat(sequences.currentValue("orders")).isEqualTo(2L);
		assertThat(sequences.currentValue("orders")).isEqualTo(2L);
		assertThat(sequences.currentValue("missing")).isNull();

		assertThat(sequences.resetSequence("orders")).isTrue();
		assertThat(seq.nextValue()).isEqualTo(1L);

		assertThat(sequences.resetSequence("orders", 50_000)).isTrue();
		assertThat(seq.nextValue()).isEqualTo(50_001L);

		assertThat(stored("orders")).containsKey("_config");
		assertThat(sequences.resetSequence("missing")).isFalse();
	}

	@Test // GH-4823
	void shouldNotStartADeletedSequenceOver() {

		MongoSequence seq = serving("deleted").sequence("deleted");

		seq.nextValue();
		raw().deleteOne(new Document("_id", "deleted"));

		assertThatExceptionOfType(InvalidDataAccessResourceUsageException.class).isThrownBy(seq::nextValue)
				.withMessageContaining("no longer exists");
		assertThat(stored("deleted")).isNull();
	}

	@Test // GH-4823
	void shouldFailRatherThanOverflow() {

		raw().insertOne(new Document("_id", "edge")
				.append("_config", new Document("valueField", "value").append("startValue", 1L).append("increment", 1L))
				.append("value", Long.MAX_VALUE - 1));

		DefaultMongoSequenceManager sequences = serving("edge");
		MongoSequence seq = sequences.sequence("edge");

		assertThat(seq.nextValue()).isEqualTo(Long.MAX_VALUE);
		assertThatExceptionOfType(ArithmeticException.class).isThrownBy(seq::nextValue);
		assertThat(sequences.currentValue("edge")).isEqualTo(Long.MAX_VALUE);

		sequences.resetSequence("edge", Long.MAX_VALUE - 5);

		assertThatExceptionOfType(ArithmeticException.class).isThrownBy(() -> seq.nextValues(10));
		assertThat(sequences.currentValue("edge")).isEqualTo(Long.MAX_VALUE - 5);
		assertThat(seq.nextValues(5)).last().isEqualTo(Long.MAX_VALUE);
	}

	@Test // GH-4823
	void shouldHandleConcurrentAccessFromSameSequenceInstance() throws Exception {

		MongoSequence seq = serving("concurrent-seq").sequence("concurrent-seq");

		Set<Long> values = concurrently(10, 100, () -> seq);

		assertThat(values).containsExactlyInAnyOrder(LongStream.rangeClosed(1, 1000).boxed().toArray(Long[]::new));
	}

	@Test // GH-4823
	void shouldHandleConcurrentCreationFromMultipleInstances() throws Exception {

		Set<Long> values = concurrently(10, 50, () -> serving("multi-instance-seq").sequence("multi-instance-seq"));

		assertThat(values).containsExactlyInAnyOrder(LongStream.rangeClosed(1, 500).boxed().toArray(Long[]::new));
		assertThat(raw().countDocuments(new Document("_id", "multi-instance-seq"))).isOne();
	}

	@Test // GH-4823
	void shouldHandleHighConcurrencyWithCustomConfiguration() throws Exception {

		Set<Long> values = concurrently(20, 25,
				() -> declaring("high-concurrency-seq", it -> it.startWith(100).incrementBy(2))
						.sequence("high-concurrency-seq"));

		assertThat(values).hasSize(500).allMatch(v -> v >= 100 && v % 2 == 0);
		assertThat(values.stream().mapToLong(Long::longValue).max()).hasValue(1098L);
	}

	@Test // GH-4823
	void contextStartShouldCreateDeclaredSequences() {

		try (AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext()) {

			context.registerBean(DefaultMongoSequenceManager.class,
					() -> DefaultMongoSequenceManager.builder(dbFactory()).sequence("boot-a").sequence("boot-b").build());
			context.refresh();

			assertThat(raw().countDocuments(new Document("_id", new Document("$in", List.of("boot-a", "boot-b")))))
					.isEqualTo(2L);
		}
	}

	@Test // GH-4823
	void contextStartShouldFailOnMismatchingDeclarations() {

		serving().createSequence(SequenceDefinition.sequence("boot-a", SequenceConfiguration.defaultConfiguration()));

		AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext();
		context.registerBean(DefaultMongoSequenceManager.class,
				() -> DefaultMongoSequenceManager.builder(dbFactory()).sequence("boot-a", it -> it.incrementBy(3)).build());

		assertThatException().isThrownBy(context::refresh)
				.withRootCauseInstanceOf(SequenceDefinitionMismatchException.class);
		assertThat(context.isActive()).isFalse();
	}

	private static Set<Long> concurrently(int threadCount, int iterationsPerThread,
			java.util.function.Supplier<MongoSequence> sequence) throws InterruptedException {

		Set<Long> values = ConcurrentHashMap.newKeySet();
		List<Throwable> errors = new ArrayList<>();
		CountDownLatch latch = new CountDownLatch(threadCount);

		for (int i = 0; i < threadCount; i++) {
			new Thread(() -> {
				try {
					MongoSequence seq = sequence.get();
					for (int j = 0; j < iterationsPerThread; j++) {
						values.add(seq.nextValue());
					}
				} catch (Throwable error) {
					synchronized (errors) {
						errors.add(error);
					}
				} finally {
					latch.countDown();
				}
			}).start();
		}

		latch.await();

		assertThat(errors).isEmpty();
		assertThat(values).hasSize(threadCount * iterationsPerThread);

		return values;
	}

	private static MongoDatabaseFactory dbFactory() {
		return template.getMongoDatabaseFactory();
	}

	private static DefaultMongoSequenceManager serving(String... names) {

		SequenceManagerConfigurationAdapter adapter = DefaultMongoSequenceManager.builder(dbFactory());
		Arrays.stream(names).forEach(adapter::sequence);

		return adapter.build();
	}

	private static DefaultMongoSequenceManager undeclared() {
		return DefaultMongoSequenceManager.builder(dbFactory()).declaredOnly(false).build();
	}

	private static DefaultMongoSequenceManager declaring(String name,
			Consumer<SequenceConfiguration.SequenceConfigurationAdapter> customizer) {
		return DefaultMongoSequenceManager.builder(dbFactory()).sequence(name, customizer).build();
	}

	private static MongoCollection<Document> raw() {
		return template.getCollection(DEFAULT_COLLECTION);
	}

	private static Document stored(String name) {
		return raw().find(new Document("_id", name)).first();
	}
}
