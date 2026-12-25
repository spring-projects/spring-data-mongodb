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
package org.springframework.data.mongodb;

import static org.assertj.core.api.Assertions.*;

import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import org.bson.Document;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import org.springframework.core.retry.RetryPolicy;
import org.springframework.core.retry.RetryTemplate;
import org.springframework.dao.ConcurrencyFailureException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.data.mongodb.core.BulkOperations.BulkMode;
import org.springframework.data.mongodb.core.MongoTemplate;
import org.springframework.data.mongodb.core.ReactiveMongoTemplate;
import org.springframework.data.mongodb.core.SimpleMongoClientDatabaseFactory;
import org.springframework.data.mongodb.core.SimpleReactiveMongoDatabaseFactory;
import org.springframework.data.mongodb.core.TransactionalMongoExceptionTranslator;
import org.springframework.data.mongodb.core.query.Query;
import org.springframework.data.mongodb.core.query.Update;
import org.springframework.data.mongodb.test.util.EnableIfReplicaSetAvailable;
import org.springframework.data.mongodb.test.util.MongoTestUtils;
import org.springframework.data.mongodb.test.util.ReplSetClient;
import org.springframework.transaction.reactive.TransactionalOperator;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;
import org.springframework.transaction.support.TransactionTemplate;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.session.ServerSession;

/**
 * Integration tests for retrying transactions using {@link TransactionalMongoExceptionTranslator}.
 *
 * @author Seonwoo Jung
 */
@EnableIfReplicaSetAvailable
class MongoTransactionRetryIntegrationTests {

	static final String DB_NAME = "tx-retry-tests";
	static final String COLLECTION_NAME = "attempts";

	static @ReplSetClient MongoClient client;
	static @ReplSetClient com.mongodb.reactivestreams.client.MongoClient reactiveClient;

	SimpleMongoClientDatabaseFactory factory;
	MongoTemplate template;
	TransactionTemplate transactionTemplate;

	@BeforeEach
	void setUp() {

		MongoTestUtils.createOrReplaceCollection(DB_NAME, COLLECTION_NAME, client);

		factory = new SimpleMongoClientDatabaseFactory(client, DB_NAME);
		factory.setExceptionTranslator(new TransactionalMongoExceptionTranslator());
		template = new MongoTemplate(factory);

		MongoTransactionManager transactionManager = new MongoTransactionManager(factory);
		transactionManager.setExceptionTranslator(factory.getExceptionTranslator());
		transactionTemplate = new TransactionTemplate(transactionManager);
	}

	@Test // GH-5150
	void retriesTransactionAfterTransientCommitFailure() throws Exception {

		RetryTemplate retryTemplate = new RetryTemplate(RetryPolicy.builder().includes(TransientDataAccessException.class)
				.maxRetries(3).delay(Duration.ofMillis(10)).build());
		AtomicInteger attempts = new AtomicInteger();
		List<Integer> completions = new ArrayList<>();

		retryTemplate.execute(() -> transactionTemplate.execute(status -> {

			TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
				@Override
				public void afterCompletion(int status) {
					completions.add(status);
				}
			});

			template.insert(new Document("attempt", attempts.incrementAndGet()), COLLECTION_NAME);

			if (attempts.get() == 1) {
				MongoResourceHolder holder = (MongoResourceHolder) TransactionSynchronizationManager.getResource(factory);
				killSession(holder.getSession().getServerSession());
			}
			return null;
		}));

		assertThat(completions).containsExactly(TransactionSynchronization.STATUS_ROLLED_BACK,
				TransactionSynchronization.STATUS_COMMITTED);
		assertThat(template.findAll(Document.class, COLLECTION_NAME)).extracting(it -> it.get("attempt"))
				.containsExactly(2);
	}

	@Test // GH-5150
	void retriesReactiveTransactionAfterTransientCommitFailure() {

		SimpleReactiveMongoDatabaseFactory factory = new SimpleReactiveMongoDatabaseFactory(reactiveClient, DB_NAME);
		ReactiveMongoTemplate template = new ReactiveMongoTemplate(factory);
		ReactiveMongoTransactionManager transactionManager = new ReactiveMongoTransactionManager(factory);
		transactionManager.setExceptionTranslator(new TransactionalMongoExceptionTranslator());
		AtomicInteger attempts = new AtomicInteger();

		Mono.defer(() -> template.insert(new Document("attempt", attempts.incrementAndGet()), COLLECTION_NAME))
				.then(org.springframework.transaction.reactive.TransactionSynchronizationManager.forCurrentTransaction())
				.doOnNext(it -> {
					if (attempts.get() == 1) {
						ReactiveMongoResourceHolder holder = (ReactiveMongoResourceHolder) it.getResource(factory);
						killSession(holder.getSession().getServerSession());
					}
				}).then().as(TransactionalOperator.create(transactionManager)::transactional)
				.retryWhen(Retry.max(3).filter(TransientDataAccessException.class::isInstance)) //
				.as(StepVerifier::create) //
				.verifyComplete();

		assertThat(this.template.findAll(Document.class, COLLECTION_NAME)).extracting(it -> it.get("attempt"))
				.containsExactly(2);
	}

	@Test // GH-5150
	void translatesWriteConflicts() {

		template.insert(new Document("_id", 1), COLLECTION_NAME);
		Update update = Update.update("value", "updated");

		try (ClientSession other = client.startSession()) {

			other.startTransaction();
			client.getDatabase(DB_NAME).getCollection(COLLECTION_NAME).updateOne(other, new Document("_id", 1),
					new Document("$set", new Document("value", "other")));

			assertThatExceptionOfType(ConcurrencyFailureException.class).isThrownBy(() -> transactionTemplate
					.execute(status -> template.updateFirst(new Query(), update, COLLECTION_NAME)));
			assertThatExceptionOfType(ConcurrencyFailureException.class).isThrownBy(() -> transactionTemplate.execute(
					status -> template.bulkOps(BulkMode.ORDERED, COLLECTION_NAME).updateOne(new Query(), update).execute()));

			other.abortTransaction();
		}
	}

	private static void killSession(ServerSession session) {
		client.getDatabase("admin").runCommand(new Document("killSessions", List.of(session.getIdentifier())));
	}
}
