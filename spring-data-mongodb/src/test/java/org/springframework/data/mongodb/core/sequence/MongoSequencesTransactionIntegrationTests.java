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

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.bson.Document;
import org.jspecify.annotations.Nullable;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.InvalidDataAccessApiUsageException;
import org.springframework.dao.InvalidDataAccessResourceUsageException;
import org.springframework.data.mongodb.MongoDatabaseFactory;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.springframework.data.mongodb.core.sequence.MongoSequenceManager.SequenceManagerConfigurationAdapter;
import org.springframework.data.mongodb.test.util.EnableIfMongoServerVersion;
import org.springframework.data.mongodb.test.util.EnableIfReplicaSetAvailable;
import org.springframework.data.mongodb.test.util.MongoTestUtils;
import org.springframework.data.mongodb.test.util.ReplSetClient;
import org.springframework.transaction.support.TransactionTemplate;

import com.mongodb.MongoCommandException;
import com.mongodb.MongoException;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;

/**
 * Integration tests for sequences obtained while a transaction is ongoing, which is where
 * {@link SequenceConfiguration#isTransactional()} decides between gaps and values coming round again.
 *
 * @author Christoph Strobl
 */
@EnableIfReplicaSetAvailable
@EnableIfMongoServerVersion(isGreaterThanEqual = "4.0")
class MongoSequencesTransactionIntegrationTests {

	private static final String DB_NAME = "sequence-tx-tests";
	private static final String COLLECTION_NAME = SequenceConfiguration.DEFAULT_COLLECTION_NAME;
	private static final String SEQUENCE_NAME = "orders";

	static @ReplSetClient MongoClient client;

	private MongoDatabaseFactory dbFactory;
	private DefaultMongoSequenceManager sequences;
	private DefaultMongoSequenceManager transactionalSequences;
	private TransactionTemplate transactionTemplate;

	@BeforeEach
	void setUp() {

		MongoTestUtils.createOrReplaceCollection(DB_NAME, COLLECTION_NAME, client);

		this.dbFactory = new SimpleMongoClientDatabaseFactory(client, DB_NAME);

		this.sequences = declaring(DefaultMongoSequenceManager.builder(dbFactory));
		this.transactionalSequences = declaring(
				DefaultMongoSequenceManager.builder(dbFactory).sequenceDefaults(it -> it.transactional(true)));
		this.transactionTemplate = new TransactionTemplate(new MongoTransactionManager(dbFactory));
		this.transactionTemplate.afterPropertiesSet();
	}

	@Test // GH-4823
	void shouldHandOutValuesWithinATransaction() {

		MongoSequence sequence = sequences.sequence(SEQUENCE_NAME);

		transactionTemplate.execute(status -> {

			assertThat(sequence.nextValue()).isOne();
			assertThat(sequence.nextValue()).isEqualTo(2L);

			return null;
		});

		assertThat(sequence.nextValue()).isEqualTo(3L);
	}

	@Test // GH-4823
	void shouldIncrementOutsideTheTransactionByDefault() {

		MongoSequence sequence = sequences.sequence(SEQUENCE_NAME);

		transactionTemplate.execute(status -> {

			sequence.nextValue();

			// already committed, so a reader not taking part in the transaction sees it
			assertThat(storedValue()).isOne();

			status.setRollbackOnly();
			return null;
		});

		assertThat(storedValue()).isOne();
	}

	@Test // GH-4823
	void shouldLeaveAGapWhenTheTransactionAskingForTheValueRollsBack() {

		MongoSequence sequence = sequences.sequence(SEQUENCE_NAME);

		transactionTemplate.execute(status -> {

			assertThat(sequence.nextValue()).isOne();

			status.setRollbackOnly();
			return null;
		});

		assertThat(sequence.nextValue()).isEqualTo(2L);
	}

	@Test // GH-4823
	void shouldNotLetASessionBoundFactoryTakeTheIncrementIntoItsTransaction() {

		try (ClientSession session = client.startSession()) {

			MongoSequence sequence = declaring(DefaultMongoSequenceManager.builder(dbFactory.withSession(session)))
					.sequence(SEQUENCE_NAME);

			session.startTransaction();
			assertThatExceptionOfType(InvalidDataAccessApiUsageException.class).isThrownBy(sequence::nextValue);
			session.abortTransaction();

			assertThat(sequence.nextValue()).isOne();
		}

		assertThat(sequences.sequence(SEQUENCE_NAME).nextValue()).isEqualTo(2L);
	}

	@Test // GH-4823
	void shouldRefuseToRunOnAFactoryBoundToAnActiveTransaction() {

		try (ClientSession session = client.startSession()) {

			DefaultMongoSequenceManager bound = declaring(
					DefaultMongoSequenceManager.builder(dbFactory.withSession(session)));
			session.startTransaction();

			assertThatExceptionOfType(InvalidDataAccessApiUsageException.class)
					.isThrownBy(() -> bound.sequence(SEQUENCE_NAME).nextValue());

			session.abortTransaction();
		}
	}

	@Test // GH-4823
	void transactionalSequenceShouldKeepTheIncrementInsideTheTransaction() {

		MongoSequence sequence = transactionalSequence();

		transactionTemplate.execute(status -> {

			assertThat(sequence.nextValue()).isOne();
			assertThat(storedDocument()).containsKey("_config").doesNotContainKey("value");
			return null;
		});

		assertThat(storedValue()).isOne();
	}

	@Test // GH-4823
	void transactionalSequenceShouldHandTheValueBackOnRollback() {

		MongoSequence sequence = transactionalSequence();

		transactionTemplate.execute(status -> {

			assertThat(sequence.nextValue()).isOne();

			status.setRollbackOnly();
			return null;
		});

		assertThat(storedDocument()).containsKey("_config").doesNotContainKey("value");
		assertThat(sequence.nextValue()).isOne();
	}

	@Test // GH-4823
	void transactionalSequenceShouldRollBackToThePreviousValue() {

		MongoSequence sequence = transactionalSequence();

		sequence.nextValue();
		sequence.nextValue();

		transactionTemplate.execute(status -> {

			assertThat(sequence.nextValue()).isEqualTo(3L);

			status.setRollbackOnly();
			return null;
		});

		assertThat(storedValue()).isEqualTo(2L);
		assertThat(sequence.nextValue()).isEqualTo(3L);
	}

	@Test // GH-4823
	void transactionalSequenceShouldBehaveLikeAnyOtherWithoutATransaction() {

		MongoSequence sequence = transactionalSequence();

		assertThat(sequence.nextValue()).isOne();
		assertThat(sequence.nextValue()).isEqualTo(2L);
	}

	@Test // GH-4823
	void shouldRejectTakingTheSameSequenceInAndOutOfTheSameTransaction() {

		MongoSequence inTransaction = transactionalSequence();
		MongoSequence outside = sequences.sequence(SEQUENCE_NAME);

		assertThat(outside.nextValue()).isOne();

		assertThatExceptionOfType(DataIntegrityViolationException.class) //
				.isThrownBy(() -> transactionTemplate.execute(status -> {

					// pins the snapshot the transaction goes on to see
					transactionalSequences.sequence("unrelated").nextValue();

					assertThat(outside.nextValue()).isEqualTo(2L);
					return inTransaction.nextValue();
				})) //
				.satisfies(ex -> assertThat(ex.getCause()).isInstanceOfSatisfying(MongoCommandException.class, cause -> {
					assertThat(cause.getErrorCode()).isEqualTo(112 /* WriteConflict */);
					assertThat(cause.hasErrorLabel(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL)).isTrue();
				}));

		assertThat(storedValue(SEQUENCE_NAME)).isEqualTo(2L);
		assertThat(storedDocument("unrelated")).doesNotContainKey("value");
	}

	@Test // GH-4823
	void shouldAskForARetryWhenTheSequenceWasCreatedAfterTheTransactionStarted() {

		MongoSequence fresh = transactionalSequence();

		assertThatExceptionOfType(SequenceNotVisibleException.class) //
				.isThrownBy(() -> transactionTemplate.execute(status -> {

					// pins the snapshot the transaction goes on to see
					transactionalSequences.sequence("unrelated").nextValue();

					return fresh.nextValue();
				})) //
				.extracting(SequenceNotVisibleException::getSequenceName).isEqualTo(SEQUENCE_NAME);

		assertThat(transactionTemplate.<Long> execute(status -> {

			transactionalSequences.sequence("unrelated").nextValue();

			return fresh.nextValue();
		})).isOne();
	}

	@Test // GH-4823
	void shouldReportADeletedTransactionalSequence() {

		MongoSequence sequence = transactionalSequence();

		sequence.nextValue();
		client.getDatabase(DB_NAME).getCollection(COLLECTION_NAME).deleteOne(new Document("_id", SEQUENCE_NAME));

		assertThatExceptionOfType(InvalidDataAccessResourceUsageException.class)
				.isThrownBy(() -> transactionTemplate.execute(status -> sequence.nextValue()))
				.withMessageContaining("no longer exists");
	}

	@Test // GH-4823
	void shouldNotInterfereWithASequenceTheTransactionDoesNotTouch() {

		MongoSequence inTransaction = transactionalSequence();
		MongoSequence otherOutside = sequences.sequence("invoices");

		transactionTemplate.execute(status -> {

			assertThat(inTransaction.nextValue()).isOne();
			assertThat(otherOutside.nextValue()).isOne();

			return null;
		});

		assertThat(storedValue(SEQUENCE_NAME)).isOne();
		assertThat(storedValue("invoices")).isOne();
	}

	@Test // GH-4823
	void anIncrementOutsideTheTransactionShouldWaitForItToEnd() throws Exception {

		MongoSequence inTransaction = transactionalSequence();
		MongoSequence outside = sequences.sequence(SEQUENCE_NAME);

		CompletableFuture<Long> concurrent = new CompletableFuture<>();

		transactionTemplate.execute(status -> {

			assertThat(inTransaction.nextValue()).isOne();

			Thread thread = new Thread(() -> {
				try {
					concurrent.complete(outside.nextValue());
				} catch (Throwable error) {
					concurrent.completeExceptionally(error);
				}
			});
			thread.setDaemon(true);
			thread.start();

			assertThatExceptionOfType(TimeoutException.class).isThrownBy(() -> concurrent.get(500, TimeUnit.MILLISECONDS));

			return null;
		});

		assertThat(concurrent.get(10, TimeUnit.SECONDS)).isEqualTo(2L);
	}

	private static DefaultMongoSequenceManager declaring(SequenceManagerConfigurationAdapter adapter) {
		return adapter.sequence(SEQUENCE_NAME).sequence("invoices").sequence("unrelated").build();
	}

	private MongoSequence transactionalSequence() {
		return transactionalSequences.sequence(SEQUENCE_NAME);
	}

	private long storedValue() {
		return storedValue(SEQUENCE_NAME);
	}

	private long storedValue(String sequenceName) {

		Document stored = storedDocument(sequenceName);

		assertThat(stored).isNotNull();

		return stored.get("value", Number.class).longValue();
	}

	private @Nullable Document storedDocument() {
		return storedDocument(SEQUENCE_NAME);
	}

	/**
	 * The sequence document as seen by a reader outside of any transaction.
	 */
	private @Nullable Document storedDocument(String sequenceName) {

		return client.getDatabase(DB_NAME).getCollection(COLLECTION_NAME).find(new Document("_id", sequenceName)).first();
	}
}
