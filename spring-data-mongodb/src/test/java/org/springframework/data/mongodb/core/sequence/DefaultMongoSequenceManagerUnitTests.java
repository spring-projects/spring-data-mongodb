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
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;
import static org.springframework.data.mongodb.core.sequence.DefaultMongoSequenceUnitTests.*;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.assertj.core.api.InstanceOfAssertFactories;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.data.mongodb.MongoDatabaseFactory;

/**
 * Unit tests for {@link DefaultMongoSequenceManager}.
 *
 * @author Jeongkyun An
 * @author Christoph Strobl
 */
@ExtendWith(MockitoExtension.class)
class DefaultMongoSequenceManagerUnitTests {

	@Mock MongoDatabaseFactory dbFactory;
	private static final Document ORDERS_FILTER = new Document("_id", "orders");

	@Mock SequenceExecutor executor;

	@Test // GH-4823
	void shouldServeUndeclaredNamesFromTheDefaults() {

		DefaultMongoSequenceManager sequences = DefaultMongoSequenceManager.builder(dbFactory).declaredOnly(false).build();

		SequenceDefinition definition = sequences.sequence("orders").getDefinition();

		assertThat(definition.getName()).isEqualTo("orders");
		assertThat(definition.getConfiguration()).isSameAs(SequenceConfiguration.defaultConfiguration());
	}

	@Test // GH-4823
	void shouldCutDeclaredSequencesFromTheDefaults() {

		DefaultMongoSequenceManager sequences = DefaultMongoSequenceManager.builder(dbFactory).declaredOnly(false)
				.sequenceDefaults(it -> it.collection("__sequences").database("counters").transactional(true)) //
				.sequence("orders") //
				.sequence("invoices", it -> it.startWith(1000).collection("elsewhere")) //
				.sequence(SequenceDefinition.sequence("standalone", SequenceConfiguration.defaultConfiguration())) //
				.build();

		SequenceDefinition orders = sequences.sequence("orders").getDefinition();
		assertThat(orders.getConfiguration().getCollectionName()).isEqualTo("__sequences");
		assertThat(orders.getConfiguration().getDatabaseName()).isEqualTo("counters");
		assertThat(orders.getConfiguration().isTransactional()).isTrue();

		SequenceDefinition invoices = sequences.sequence("invoices").getDefinition();
		assertThat(invoices.getConfiguration().getCollectionName()).isEqualTo("elsewhere");
		assertThat(invoices.getConfiguration().getStartValue()).isEqualTo(1000);
		assertThat(invoices.getConfiguration().getDatabaseName()).isEqualTo("counters");

		SequenceDefinition standalone = sequences.sequence("standalone").getDefinition();
		assertThat(standalone.getConfiguration().getCollectionName())
				.isEqualTo(SequenceConfiguration.DEFAULT_COLLECTION_NAME);
		assertThat(standalone.getConfiguration().isTransactional()).isFalse();

		assertThat(sequences.sequence("undeclared").getDefinition().getConfiguration().getCollectionName())
				.isEqualTo("__sequences");
	}

	@Test // GH-4823
	void shouldHandOutTheSameDeclaredSequence() {

		DefaultMongoSequenceManager sequences = DefaultMongoSequenceManager.builder(dbFactory).sequence("orders").build();

		assertThat(sequences.sequence("orders")).isSameAs(sequences.sequence("orders"));
	}

	@Test // GH-4823
	void shouldRefuseUndeclaredNamesByDefault() {

		DefaultMongoSequenceManager sequences = DefaultMongoSequenceManager.builder(executor).sequence("orders").build();

		assertThat(sequences.sequence("orders").getName()).isEqualTo("orders");
		assertThatExceptionOfType(NoSuchSequenceException.class).isThrownBy(() -> sequences.sequence("typo"));

		verifyNoInteractions(executor);
	}

	@Test // GH-4823
	void declaredOnlyShouldRefuseUndeclaredNames() {

		DefaultMongoSequenceManager sequences = DefaultMongoSequenceManager.builder(executor).sequence("orders")
				.declaredOnly(true).build();

		assertThat(sequences.sequence("orders").getName()).isEqualTo("orders");
		assertThatExceptionOfType(NoSuchSequenceException.class).isThrownBy(() -> sequences.sequence("typo"))
				.extracting(NoSuchSequenceException::getSequenceName).isEqualTo("typo");
		assertThatExceptionOfType(NoSuchSequenceException.class).isThrownBy(() -> sequences.currentValue("typo"));
		assertThatExceptionOfType(NoSuchSequenceException.class).isThrownBy(() -> sequences.resetSequence("typo"));

		verifyNoInteractions(executor);
	}

	@Test // GH-4823
	void shouldRejectDeclaringASequenceTwice() {

		assertThatIllegalArgumentException()
				.isThrownBy(() -> DefaultMongoSequenceManager.builder(executor).sequence("orders")
						.sequence(SequenceDefinition.sequence("orders", SequenceConfiguration.defaultConfiguration())).build())
				.withMessageContaining("orders");
		assertThatIllegalArgumentException().isThrownBy(() -> DefaultMongoSequenceManager.builder(executor)
				.sequence("orders").sequence("orders", it -> it.incrementBy(5)).build()).withMessageContaining("orders");
		assertThatIllegalArgumentException().isThrownBy(() -> DefaultMongoSequenceManager.builder(executor)
				.sequences(List.of(SequenceDefinition.sequence("orders", SequenceConfiguration.defaultConfiguration()),
						SequenceDefinition.sequence("orders", SequenceConfiguration.defaultConfiguration())))
				.build());
	}

	@Test // GH-4823
	void startShouldEnsureEveryDeclaredSequenceAndReportAllMismatches() {

		when(executor.execute(ensuring())).thenAnswer(invocation -> {
			SequenceDefinition definition = invocation.<SequenceRequest> getArgument(0).definition();
			return new SequenceResponse(definition, definition.getName().equals("orders") ? stored(1, 1) : stored(1, 99));
		});

		DefaultMongoSequenceManager sequences = DefaultMongoSequenceManager.builder(executor).sequence("orders")
				.sequence("invoices").sequence("receipts").build();

		assertThatExceptionOfType(SequenceDefinitionMismatchException.class).isThrownBy(sequences::start).satisfies(ex -> {
			assertThat(ex.getSequenceName()).isEqualTo("invoices");
			assertThat(ex.getSuppressed()).singleElement().isInstanceOfSatisfying(SequenceDefinitionMismatchException.class,
					suppressed -> assertThat(suppressed.getSequenceName()).isEqualTo("receipts"));
		});

		assertThat(sequences.isRunning()).isFalse();
		verify(executor, times(3)).execute(ensuring());
	}

	@Test // GH-4823
	void startShouldFailFastIfServerDown() {

		DataAccessResourceFailureException failure = new DataAccessResourceFailureException("down");
		when(executor.execute(ensuring())).thenThrow(failure);

		DefaultMongoSequenceManager sequences = DefaultMongoSequenceManager.builder(executor).sequence("orders")
				.sequence("invoices").build();

		assertThatExceptionOfType(DataAccessResourceFailureException.class).isThrownBy(sequences::start).isSameAs(failure);
		assertThat(sequences.isRunning()).isFalse();
		verify(executor, times(1)).execute(ensuring());
	}

	@Test // GH-4823
	void startShouldNotEnsureAgainOnFirstUse() {

		when(executor.execute(ensuring())).thenAnswer(respond(stored(1, 1)));
		when(executor.execute(advancing())).thenAnswer(respond(new Document("value", 1L)));

		DefaultMongoSequenceManager sequences = DefaultMongoSequenceManager.builder(executor).sequence("orders").build();

		sequences.start();

		assertThat(sequences.isRunning()).isTrue();
		assertThat(sequences.sequence("orders").nextValue()).isOne();
		verify(executor, times(1)).execute(ensuring());
	}

	@Test // GH-4823
	void managementShouldUseTheDeclaredValueField() {

		when(executor.execute(readingFrom(ORDERS_FILTER))).thenAnswer(respond(stored("seq", 1, 1).append("seq", 41L)));
		when(executor.execute(updating())).thenAnswer(respond(new Document()));

		DefaultMongoSequenceManager sequences = DefaultMongoSequenceManager.builder(executor)
				.sequence("orders", it -> it.valueField("seq")).build();

		assertThat(sequences.currentValue("orders")).isEqualTo(41L);
		assertThat(sequences.resetSequence("orders")).isTrue();
		assertThat(sequences.resetSequence("orders", 7)).isTrue();

		verify(executor).execute(updatingWith(Document.parse("{ $unset : { seq : '' } }")));
		verify(executor).execute(updatingWith(new Document("$set", new Document("seq", 7L))));
	}

	@Test // GH-4823
	void managementShouldUseTheStoredValueField() {

		when(executor.execute(readingFrom(ORDERS_FILTER))).thenAnswer(respond(stored("seq", 1, 1).append("seq", 41L)));
		when(executor.execute(updating())).thenAnswer(respond(new Document()));

		DefaultMongoSequenceManager sequences = DefaultMongoSequenceManager.builder(executor).declaredOnly(false).build();

		assertThat(sequences.currentValue("orders")).isEqualTo(41L);
		assertThat(sequences.resetSequence("orders")).isTrue();

		verify(executor).execute(updatingWith(Document.parse("{ $unset : { seq : '' } }")));
	}

	@Test // GH-4823
	void resetShouldReportAMissingSequence() {

		assertThat(DefaultMongoSequenceManager.builder(executor).sequence("orders").build().resetSequence("orders", 7))
				.isFalse();

		verify(executor, never()).execute(updating());
	}

	@Test // GH-4823
	void managementShouldTreatADocumentWithoutRulesAsNoSequence() {

		when(executor.execute(reading())).thenAnswer(respond(new Document("value", 41L)));

		DefaultMongoSequenceManager sequences = DefaultMongoSequenceManager.builder(executor).sequence("orders").build();

		assertThat(sequences.currentValue("orders")).isNull();
		assertThat(sequences.resetSequence("orders")).isFalse();
		assertThat(sequences.resetSequence("orders", 7)).isFalse();

		verify(executor, never()).execute(updating());
		verify(executor, never()).execute(ensuring());
	}

	@Test // GH-4823
	void createSequenceShouldRegisterTheNameItCreated() {

		when(executor.execute(ensuring())).thenAnswer(respond(stored(1, 1)));

		DefaultMongoSequenceManager sequences = DefaultMongoSequenceManager.builder(executor).declaredOnly(true).build();

		assertThatExceptionOfType(NoSuchSequenceException.class).isThrownBy(() -> sequences.sequence("orders"));

		sequences.createSequence(SequenceDefinition.sequence("orders", SequenceConfiguration.defaultConfiguration()));

		assertThat(sequences.sequence("orders").getDefinition().getName()).isEqualTo("orders");
	}

	@Test // GH-4823
	void createSequenceShouldNotRegisterWhatItCouldNotVerify() {

		when(executor.execute(ensuring())).thenAnswer(respond(stored(1, 99)));

		DefaultMongoSequenceManager sequences = DefaultMongoSequenceManager.builder(executor).declaredOnly(true).build();

		assertThatExceptionOfType(SequenceDefinitionMismatchException.class).isThrownBy(() -> sequences
				.createSequence(SequenceDefinition.sequence("orders", SequenceConfiguration.defaultConfiguration())));
		assertThatExceptionOfType(NoSuchSequenceException.class).isThrownBy(() -> sequences.sequence("orders"));
	}

	@Test // GH-4823
	void createSequenceShouldRefuseANameItAlreadyServesDifferently() {

		when(executor.execute(ensuring())).thenAnswer(respond(stored(1, 1)));

		DefaultMongoSequenceManager sequences = DefaultMongoSequenceManager.builder(executor).build();

		sequences.createSequence(SequenceDefinition.sequence("orders", SequenceConfiguration.defaultConfiguration()));

		assertThatIllegalArgumentException()
				.isThrownBy(
						() -> sequences.createSequence(SequenceDefinition.sequence("orders", it -> it.collection("elsewhere"))))
				.withMessage("Sequence [orders] is set up in [%s] and cannot be created in [elsewhere]",
						SequenceConfiguration.DEFAULT_COLLECTION_NAME);

		assertThatIllegalArgumentException()
				.isThrownBy(() -> sequences.createSequence(
						SequenceDefinition.sequence("orders", it -> it.database("counters").collection("elsewhere"))))
				.withMessageEndingWith("cannot be created in [counters.elsewhere]");

		assertThat(sequences.sequence("orders").getDefinition().getConfiguration().getCollectionName())
				.isEqualTo(SequenceConfiguration.DEFAULT_COLLECTION_NAME);
	}

	@Test // GH-4823
	void createSequenceShouldRefuseToRedefineADeclaredSequence() {

		DefaultMongoSequenceManager sequences = DefaultMongoSequenceManager.builder(executor)
				.sequence("orders", it -> it.startWith(1000)).autoStartup(false).build();

		assertThatExceptionOfType(SequenceDefinitionMismatchException.class)
				.isThrownBy(() -> sequences.createSequence(SequenceDefinition.sequence("orders", it -> it.startWith(1))))
				.extracting(SequenceDefinitionMismatchException::getSequenceName).isEqualTo("orders");

		verifyNoInteractions(executor);
	}

	@Test // GH-4823
	void createSequenceShouldReuseTheSequenceItAlreadyServes() {

		when(executor.execute(ensuring())).thenAnswer(respond(stored(1, 1)));

		DefaultMongoSequenceManager sequences = DefaultMongoSequenceManager.builder(executor).build();
		SequenceDefinition definition = SequenceDefinition.sequence("orders", SequenceConfiguration.defaultConfiguration());

		sequences.createSequence(definition);
		MongoSequence created = sequences.sequence("orders");

		sequences.createSequence(definition);

		assertThat(sequences.sequence("orders")).isSameAs(created);
	}

	@Test // GH-4823
	void createSequenceShouldRefuseToMoveANameServedFromTheDefaults() {

		DefaultMongoSequenceManager sequences = DefaultMongoSequenceManager.builder(executor).declaredOnly(false).build();

		sequences.sequence("orders");

		assertThatIllegalArgumentException()
				.isThrownBy(
						() -> sequences.createSequence(SequenceDefinition.sequence("orders", it -> it.collection("elsewhere"))))
				.withMessage("Sequence [orders] may already be served from [%s] and cannot be created in [elsewhere]",
						SequenceConfiguration.DEFAULT_COLLECTION_NAME);

		verifyNoInteractions(executor);
	}

	@Test // GH-4823
	void createSequenceShouldRefuseToMoveANameServedFromTheDefaultsOnceEvicted() {

		DefaultMongoSequenceManager sequences = DefaultMongoSequenceManager.builder(executor).declaredOnly(false)
				.managementCacheSize(1).build();

		sequences.sequence("orders");
		sequences.sequence("evicting");

		assertThatIllegalArgumentException().isThrownBy(
				() -> sequences.createSequence(SequenceDefinition.sequence("orders", it -> it.collection("elsewhere"))));

		verifyNoInteractions(executor);
	}

	@Test // GH-4823
	void createSequenceShouldTakeOverANameServedFromTheDefaultsWhereTheDefaultsPutIt() {

		when(executor.execute(ensuring())).thenAnswer(respond(stored(1, 1)));

		DefaultMongoSequenceManager sequences = DefaultMongoSequenceManager.builder(executor).declaredOnly(false).build();

		sequences.sequence("orders");
		sequences.createSequence(SequenceDefinition.sequence("orders", SequenceConfiguration.defaultConfiguration()));

		assertThat(sequences.sequence("orders").getDefinition().getConfiguration().getCollectionName())
				.isEqualTo(SequenceConfiguration.DEFAULT_COLLECTION_NAME);
	}

	@Test // GH-4823
	void concurrentCreatesShouldSettleTheNameBeforeWriting() throws Exception {

		CountDownLatch firstWriting = new CountDownLatch(1);
		CountDownLatch releaseFirst = new CountDownLatch(1);

		when(executor.execute(ensuring())).thenAnswer(invocation -> {

			SequenceRequest request = invocation.getArgument(0);

			if (request.definition().getConfiguration().getCollectionName().equals("first")) {
				firstWriting.countDown();
				releaseFirst.await();
			}

			return new SequenceResponse(request.definition(), stored(1, 1));
		});

		DefaultMongoSequenceManager sequences = DefaultMongoSequenceManager.builder(executor).build();

		CompletableFuture<Void> first = CompletableFuture
				.runAsync(() -> sequences.createSequence(SequenceDefinition.sequence("orders", it -> it.collection("first"))));
		assertThat(firstWriting.await(5, TimeUnit.SECONDS)).isTrue();

		CompletableFuture<Void> second = CompletableFuture
				.runAsync(() -> sequences.createSequence(SequenceDefinition.sequence("orders", it -> it.collection("second"))));

		assertThatExceptionOfType(TimeoutException.class).isThrownBy(() -> second.get(500, TimeUnit.MILLISECONDS));

		releaseFirst.countDown();
		first.get(5, TimeUnit.SECONDS);

		assertThatExceptionOfType(ExecutionException.class).isThrownBy(() -> second.get(5, TimeUnit.SECONDS))
				.withCauseInstanceOf(IllegalArgumentException.class);
		verify(executor, never())
				.execute(argThat(it -> it != null && it.definition().getConfiguration().getCollectionName().equals("second")));
	}

	@Test // GH-4823
	void aContextShouldStartOnlyWhatAsksForIt() {

		when(executor.execute(ensuring())).thenAnswer(respond(stored(1, 1)));

		DefaultMongoSequenceManager auto = DefaultMongoSequenceManager.builder(executor).sequence("orders").build();
		DefaultMongoSequenceManager deferred = DefaultMongoSequenceManager.builder(executor).sequence("invoices")
				.autoStartup(false).build();

		try (GenericApplicationContext context = new GenericApplicationContext()) {

			context.registerBean("auto", DefaultMongoSequenceManager.class, () -> auto);
			context.registerBean("deferred", DefaultMongoSequenceManager.class, () -> deferred);
			context.refresh();

			assertThat(auto.isRunning()).isTrue();
			assertThat(deferred.isRunning()).isFalse();
		}

		verify(executor, times(1)).execute(ensuring());
	}

	@Test // GH-4823
	void deferredSequencesShouldStillBeHeldAgainstWhatIsStoredOnFirstUse() {

		DefaultMongoSequenceManager sequences = DefaultMongoSequenceManager.builder(executor).sequence("orders")
				.autoStartup(false).build();

		assertThat(sequences.isAutoStartup()).isFalse();
		verifyNoInteractions(executor);

		when(executor.execute(ensuring())).thenAnswer(respond(stored(1, 99)));

		assertThatExceptionOfType(SequenceDefinitionMismatchException.class)
				.isThrownBy(() -> sequences.sequence("orders").nextValue());
	}

	@Test // GH-4823
	void shouldStartAutomaticallyByDefault() {
		assertThat(DefaultMongoSequenceManager.builder(executor).build().isAutoStartup()).isTrue();
	}

	@Test // GH-4823
	void sealShouldSettleTheSequencesItServes() {

		when(executor.execute(ensuring())).thenAnswer(respond(stored(1, 1)));

		DefaultMongoSequenceManager sequences = DefaultMongoSequenceManager.builder(executor).sequence("orders").build();

		sequences.createSequence(SequenceDefinition.sequence("invoices", SequenceConfiguration.defaultConfiguration()));

		assertThat(sequences.isSealed()).isFalse();
		sequences.seal();
		assertThat(sequences.isSealed()).isTrue();

		assertThat(sequences.sequence("orders").getDefinition().getName()).isEqualTo("orders");
		assertThat(sequences.sequence("invoices").getDefinition().getName()).isEqualTo("invoices");

		assertThatExceptionOfType(NoSuchSequenceException.class).isThrownBy(() -> sequences.sequence("receipts"));
		assertThatIllegalStateException().isThrownBy(() -> sequences
				.createSequence(SequenceDefinition.sequence("receipts", SequenceConfiguration.defaultConfiguration())));
	}

	@Test // GH-4823
	void sealShouldCutOffNamesItHadServedBefore() {

		DefaultMongoSequenceManager sequences = DefaultMongoSequenceManager.builder(executor).declaredOnly(false).build();

		assertThat(sequences.sequence("receipts").getDefinition().getName()).isEqualTo("receipts");

		sequences.seal();

		assertThatExceptionOfType(NoSuchSequenceException.class).isThrownBy(() -> sequences.sequence("receipts"));
		verifyNoInteractions(executor);
	}

	@Test // GH-4823
	void sealShouldBeOneWayAndRepeatable() {

		DefaultMongoSequenceManager sequences = DefaultMongoSequenceManager.builder(executor).build();

		sequences.seal();
		sequences.seal();

		assertThat(sequences.isSealed()).isTrue();
	}

	@Test // GH-4823
	void configureShouldHandTheSetupToTheConfigurer() {

		MongoSequenceManager sequences = MongoSequenceManager.configure(dbFactory, it -> it
				.sequenceDefaults(defaults -> defaults.collection("__sequences")).sequence("orders").declaredOnly(true));

		assertThat(sequences.sequence("orders")).asInstanceOf(InstanceOfAssertFactories.type(DefaultMongoSequence.class))
				.extracting(DefaultMongoSequence::getDefinition).extracting(SequenceDefinition::getConfiguration)
				.extracting(SequenceConfiguration::getCollectionName).isEqualTo("__sequences");

		assertThatExceptionOfType(NoSuchSequenceException.class).isThrownBy(() -> sequences.sequence("receipts"));
	}

	@Test // GH-4823
	void configureShouldRejectInvalidArguments() {

		assertThatIllegalArgumentException().isThrownBy(() -> MongoSequenceManager.configure(null, it -> {}));
		assertThatIllegalArgumentException().isThrownBy(() -> MongoSequenceManager.configure(dbFactory, null));
	}

	@Test // GH-4823
	void shouldRejectInvalidArguments() {

		DefaultMongoSequenceManager sequences = DefaultMongoSequenceManager.builder(executor).build();

		assertThatIllegalArgumentException().isThrownBy(() -> sequences.sequence(null));

		assertThatIllegalArgumentException()
				.isThrownBy(() -> DefaultMongoSequenceManager.builder((MongoDatabaseFactory) null));
		assertThatIllegalArgumentException().isThrownBy(() -> DefaultMongoSequenceManager.builder((SequenceExecutor) null));
		assertThatIllegalArgumentException().isThrownBy(() -> sequences.sequence(""));
		assertThatIllegalArgumentException().isThrownBy(() -> sequences.createSequence(null));
		assertThatIllegalArgumentException()
				.isThrownBy(() -> DefaultMongoSequenceManager.builder(executor).managementCacheSize(0));
		assertThatIllegalArgumentException().isThrownBy(() -> DefaultMongoSequenceManager.builder(executor)
				.sequences(java.util.Arrays.asList((SequenceDefinition) null)).build());
	}

	private static SequenceRequest updatingWith(Document update) {
		return argThat(it -> it instanceof SequenceRequests.UpdateRequest updating
				&& updating.filter().equals(ORDERS_FILTER) && updating.update().equals(update));
	}

	private static SequenceRequest readingFrom(Document filter) {
		return argThat(
				it -> it != null && it.type() == SequenceRequest.SequenceRequestType.READ && it.filter().equals(filter));
	}

}
