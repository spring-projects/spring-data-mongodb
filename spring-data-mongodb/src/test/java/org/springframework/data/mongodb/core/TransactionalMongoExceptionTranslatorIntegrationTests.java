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
package org.springframework.data.mongodb.core;

import static org.assertj.core.api.Assertions.*;
import static org.springframework.data.mongodb.core.query.Criteria.*;
import static org.springframework.data.mongodb.core.query.Query.*;

import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.test.StepVerifier;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.util.function.Supplier;

import org.bson.Document;
import org.bson.types.ObjectId;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import org.springframework.core.retry.RetryListener;
import org.springframework.core.retry.RetryPolicy;
import org.springframework.core.retry.RetryState;
import org.springframework.core.retry.RetryTemplate;
import org.springframework.core.retry.Retryable;
import org.springframework.dao.ConcurrencyFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.data.mongodb.MongoTransactionManager;
import org.springframework.data.mongodb.ReactiveMongoTransactionManager;
import org.springframework.data.mongodb.core.BulkOperations.BulkMode;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.data.mongodb.test.util.EnableIfMongoServerVersion;
import org.springframework.data.mongodb.test.util.EnableIfReplicaSetAvailable;
import org.springframework.data.mongodb.test.util.ReplSetClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import org.springframework.transaction.support.TransactionTemplate;

import com.mongodb.MongoCommandException;
import com.mongodb.MongoException;
import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.Updates;

/**
 * Integration tests for {@link TransactionalMongoExceptionTranslator} against a replica set.
 *
 * @author Doyeon Lee
 */
@EnableIfReplicaSetAvailable
@EnableIfMongoServerVersion(isGreaterThanEqual = "4.0")
class TransactionalMongoExceptionTranslatorIntegrationTests {

	private static final String DATABASE = "transaction-translation-tests";
	private static final String COLLECTION = "conflicts";

	static @ReplSetClient MongoClient client;
	static @ReplSetClient com.mongodb.reactivestreams.client.MongoClient reactiveClient;

	private final SimpleMongoClientDatabaseFactory factory = new SimpleMongoClientDatabaseFactory(client, DATABASE);
	private final SimpleReactiveMongoDatabaseFactory reactiveFactory = new SimpleReactiveMongoDatabaseFactory(
			reactiveClient, DATABASE);
	private final TransactionTemplate transactions = new TransactionTemplate(new MongoTransactionManager(factory));
	private final TransactionalOperator reactiveTransactions = TransactionalOperator
			.create(new ReactiveMongoTransactionManager(reactiveFactory));

	private final MongoCollection<Document> collection = client.getDatabase(DATABASE).getCollection(COLLECTION);
	private final ClientSession writer = client.startSession();
	private final ObjectId id = new ObjectId();
	private final Query query = query(where("_id").is(id));

	@BeforeEach
	void startConflictingWrite() {

		// Hold an uncommitted write while the template starts its own transaction.
		collection.insertOne(new Document("_id", id).append("value", 0));
		writer.startTransaction();
		collection.updateOne(writer, new Document("_id", id), Updates.set("value", 1));
	}

	@AfterEach
	void cleanUp() {

		writer.close();
		collection.deleteOne(new Document("_id", id));
	}

	@ParameterizedTest(name = "findAndReplace with transactional translator = {0}") // GH-5150
	@ValueSource(booleans = { false, true })
	void translatesWriteConflict(boolean transactionalTranslator) {

		MongoTemplate template = template(transactionalTranslator);
		Supplier<Document> replace = () -> transactions
				.execute(status -> template.findAndReplace(query, new Document("value", 2), COLLECTION));

		assertThatThrownBy(replace::get).satisfies(error -> assertWriteConflict(error, transactionalTranslator));

		writer.commitTransaction();
		assertThat(replace.get()).containsEntry("value", 1);
		assertThat(collection.find(new Document("_id", id)).first()).containsEntry("value", 2);
	}

	@ParameterizedTest(name = "reactive findAndReplace with transactional translator = {0}") // GH-5150
	@ValueSource(booleans = { false, true })
	void translatesReactiveWriteConflict(boolean transactionalTranslator) {

		Mono<Document> replace = reactiveTemplate(transactionalTranslator)
				.findAndReplace(query, new Document("value", 2), COLLECTION).as(reactiveTransactions::transactional);

		StepVerifier.create(replace).verifyErrorSatisfies(error -> assertWriteConflict(error, transactionalTranslator));

		writer.commitTransaction();
		StepVerifier.create(replace).assertNext(previous -> assertThat(previous).containsEntry("value", 1))
				.verifyComplete();
		assertThat(collection.find(new Document("_id", id)).first()).containsEntry("value", 2);
	}

	@Test // GH-5150
	void retryTemplateRetriesTheEntireTransactionAfterWriteConflict() {

		MongoTemplate template = template(true);
		RetryTemplate retries = new RetryTemplate(
				RetryPolicy.builder().includes(TransientDataAccessException.class).maxRetries(1).delay(Duration.ZERO).build());
		retries.setRetryListener(new RetryListener() {
			@Override
			public void beforeRetry(RetryPolicy policy, Retryable<?> retryable, RetryState state) {

				assertWriteConflict(state.getLastException(), true);
				writer.commitTransaction();
			}
		});

		Document previous = retries.invoke(
				() -> transactions.execute(status -> template.findAndReplace(query, new Document("value", 2), COLLECTION)));

		assertThat(previous).containsEntry("value", 1);
		assertThat(collection.find(new Document("_id", id)).first()).containsEntry("value", 2);
	}

	@Test // GH-5150
	void retryWhenRetriesTheEntireTransactionAfterWriteConflict() {

		Retry retry = Retry.max(1).filter(TransientDataAccessException.class::isInstance).doBeforeRetryAsync(signal -> {

			assertWriteConflict(signal.failure(), true);
			return Mono.fromRunnable(writer::commitTransaction).subscribeOn(Schedulers.boundedElastic()).then();
		});

		reactiveTemplate(true).findAndReplace(query, new Document("value", 2), COLLECTION)
				.as(reactiveTransactions::transactional).retryWhen(retry).as(StepVerifier::create)
				.assertNext(previous -> assertThat(previous).containsEntry("value", 1)).verifyComplete();

		assertThat(collection.find(new Document("_id", id)).first()).containsEntry("value", 2);
	}

	@Test // GH-5150
	void exposesTransientBulkWriteConflict() {

		MongoTemplate template = template(true);

		assertThatThrownBy(() -> transactions.execute(
				status -> template.bulkOps(BulkMode.ORDERED, COLLECTION).updateOne(query, Update.update("value", 2)).execute()))
				.satisfies(TransactionalMongoExceptionTranslatorIntegrationTests::assertBulkConflict);
	}

	@Test // GH-5150
	void exposesTransientReactiveBulkWriteConflict() {

		reactiveTemplate(true).bulkOps(BulkMode.ORDERED, COLLECTION).updateOne(query, Update.update("value", 2)).execute()
				.as(reactiveTransactions::transactional).as(StepVerifier::create)
				.verifyErrorSatisfies(TransactionalMongoExceptionTranslatorIntegrationTests::assertBulkConflict);
	}

	private MongoTemplate template(boolean transactionalTranslator) {

		if (transactionalTranslator) {
			factory.setExceptionTranslator(new TransactionalMongoExceptionTranslator());
		}
		return new MongoTemplate(factory);
	}

	private ReactiveMongoTemplate reactiveTemplate(boolean transactionalTranslator) {

		if (transactionalTranslator) {
			reactiveFactory.setExceptionTranslator(new TransactionalMongoExceptionTranslator());
		}
		return new ReactiveMongoTemplate(reactiveFactory);
	}

	private static void assertBulkConflict(Throwable error) {

		assertThat(error).isInstanceOf(TransientDataAccessException.class).rootCause()
				.isInstanceOfSatisfying(MongoException.class, mongo -> {
					assertThat(mongo.getCode()).isEqualTo(112);
					assertThat(mongo.getErrorLabels()).contains(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL);
				});
	}

	private static void assertWriteConflict(Throwable error, boolean transactionalTranslator) {

		if (transactionalTranslator) {
			assertThat(error).isInstanceOf(ConcurrencyFailureException.class);
			error = error.getCause();
		}

		assertThat(error).isExactlyInstanceOf(DataIntegrityViolationException.class).cause()
				.isInstanceOfSatisfying(MongoCommandException.class, command -> {
					assertThat(command.getCode()).isEqualTo(112);
					assertThat(command.getErrorCodeName()).isEqualTo("WriteConflict");
					assertThat(command.getErrorLabels()).contains(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL);
				});
	}
}
