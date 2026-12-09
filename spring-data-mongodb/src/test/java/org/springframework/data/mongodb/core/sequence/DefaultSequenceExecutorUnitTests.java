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

import org.bson.Document;
import org.bson.conversions.Bson;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.InvalidDataAccessApiUsageException;
import org.springframework.data.mongodb.MongoDatabaseFactory;
import org.springframework.data.mongodb.core.MongoExceptionTranslator;

import com.mongodb.MongoCommandException;
import com.mongodb.MongoException;
import com.mongodb.MongoSocketReadException;
import com.mongodb.ReadPreference;
import com.mongodb.ServerAddress;
import com.mongodb.WriteConcern;
import com.mongodb.client.FindIterable;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.ReturnDocument;
import com.mongodb.client.result.UpdateResult;

/**
 * Unit tests for {@link DefaultSequenceExecutor}.
 *
 * @author Jeongkyun An
 * @author Christoph Strobl
 */
@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.LENIENT)
class DefaultSequenceExecutorUnitTests {

	private static final SequenceDefinition ORDERS = SequenceDefinition.sequence("orders",
			SequenceConfiguration.defaultConfiguration());
	private static final Document FILTER = new Document("_id", "orders");
	private static final List<Document> UPDATE = List.of(new Document("$set", new Document("value", 1)));
	private static final Document PROJECTION = new Document("_id", 0).append("value", 1);
	private static final Document RULES = new Document("_id", 0).append("_config", 1);

	@Mock MongoDatabaseFactory dbFactory;
	@Mock MongoDatabase database;
	@Mock MongoCollection<Document> collection;

	@Captor ArgumentCaptor<FindOneAndUpdateOptions> options;

	private DefaultSequenceExecutor executor;

	@BeforeEach
	void setUp() {

		when(dbFactory.getMongoDatabase()).thenReturn(database);
		when(database.getCollection(SequenceConfiguration.DEFAULT_COLLECTION_NAME)).thenReturn(collection);
		when(dbFactory.getExceptionTranslator()).thenReturn(MongoExceptionTranslator.DEFAULT_EXCEPTION_TRANSLATOR);
		when(collection.withReadPreference(any())).thenReturn(collection);
		when(collection.withWriteConcern(any())).thenReturn(collection);
		when(collection.getWriteConcern()).thenReturn(WriteConcern.ACKNOWLEDGED);

		executor = new DefaultSequenceExecutor(dbFactory);
	}

	@Test // GH-4823
	void shouldReadAndWriteOnThePrimary() {

		FindIterable<Document> found = mock(FindIterable.class);
		when(collection.find(any(Bson.class))).thenReturn(found);

		executor.execute(read(ORDERS, false));
		executor.execute(advance(ORDERS));

		verify(collection, times(2)).withReadPreference(ReadPreference.primary());
	}

	@Test // GH-4823
	void shouldLiftAnUnacknowledgedWriteConcern() {

		when(collection.getWriteConcern()).thenReturn(WriteConcern.UNACKNOWLEDGED);

		executor.execute(advance(ORDERS));

		verify(collection).withWriteConcern(WriteConcern.ACKNOWLEDGED);
	}

	@Test // GH-4823
	void shouldLeaveAnAcknowledgedWriteConcernAlone() {

		when(collection.getWriteConcern()).thenReturn(WriteConcern.MAJORITY);

		executor.execute(advance(ORDERS));

		verify(collection, never()).withWriteConcern(any());
	}

	@Test // GH-4823
	void ensureShouldUpsertAndReadTheDocumentBack() {

		when(collection.findOneAndUpdate(any(Bson.class), anyList(), any(FindOneAndUpdateOptions.class)))
				.thenReturn(stored(1, 1));

		assertThat(executor.execute(ensure(ORDERS)).storedDefinition()).isSameAs(ORDERS);

		verify(collection).findOneAndUpdate(eq(FILTER), eq(UPDATE), options.capture());
		assertThat(options.getValue().isUpsert()).isTrue();
		assertThat(options.getValue().getReturnDocument()).isEqualTo(ReturnDocument.AFTER);
		assertThat(options.getValue().getProjection()).isEqualTo(RULES);
	}

	@Test // GH-4823
	void ensureShouldRetryOnceWhenAConcurrentCreatorWon() {

		when(collection.findOneAndUpdate(any(Bson.class), anyList(), any(FindOneAndUpdateOptions.class)))
				.thenThrow(serverError(11000)).thenReturn(stored(1, 1));

		assertThat(executor.execute(ensure(ORDERS)).hasCountingRules()).isTrue();

		verify(collection, times(2)).findOneAndUpdate(any(Bson.class), anyList(), any(FindOneAndUpdateOptions.class));
	}

	@Test // GH-4823
	void ensureShouldPassOtherErrorsOn() {

		when(collection.findOneAndUpdate(any(Bson.class), anyList(), any(FindOneAndUpdateOptions.class)))
				.thenThrow(serverError(2));

		assertThatExceptionOfType(DataAccessException.class).isThrownBy(() -> executor.execute(ensure(ORDERS)))
				.withCauseInstanceOf(MongoCommandException.class);

		verify(collection, times(1)).findOneAndUpdate(any(Bson.class), anyList(), any(FindOneAndUpdateOptions.class));
	}

	@Test // GH-4823
	void advanceShouldNeverUpsertAndReadBackTheGivenProjection() {

		when(collection.findOneAndUpdate(any(Bson.class), anyList(), any(FindOneAndUpdateOptions.class)))
				.thenReturn(new Document("value", 1L));

		assertThat(executor.execute(advance(ORDERS)).value()).isOne();

		verify(collection).findOneAndUpdate(eq(FILTER), eq(UPDATE), options.capture());
		assertThat(options.getValue().isUpsert()).isFalse();
		assertThat(options.getValue().getReturnDocument()).isEqualTo(ReturnDocument.AFTER);
		assertThat(options.getValue().getProjection()).isEqualTo(PROJECTION);
	}

	@Test // GH-4823
	void shouldTranslateDriverFailuresKeepingTheCause() {

		MongoCommandException writeConflict = serverError(112);
		writeConflict.addLabel(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL);

		when(collection.findOneAndUpdate(any(Bson.class), anyList(), any(FindOneAndUpdateOptions.class)))
				.thenThrow(writeConflict);
		when(collection.find(any(Bson.class))).thenThrow(new MongoSocketReadException("gone", new ServerAddress()));

		assertThatExceptionOfType(DataIntegrityViolationException.class).isThrownBy(() -> executor.execute(advance(ORDERS)))
				.satisfies(ex -> {
					assertThat(ex.getCause()).isSameAs(writeConflict);
					assertThat(MongoExceptionTranslator.DEFAULT_EXCEPTION_TRANSLATOR.isTransientFailure(ex)).isTrue();
				});
		assertThatExceptionOfType(DataAccessResourceFailureException.class)
				.isThrownBy(() -> executor.execute(read(ORDERS, false))).withCauseInstanceOf(MongoSocketReadException.class);
	}

	@Test // GH-4823
	void shouldPassOnWhatTheTranslatorDoesNotKnow() {

		IllegalArgumentException failure = new IllegalArgumentException("not a driver failure");
		when(collection.updateOne(any(Bson.class), any(Bson.class))).thenThrow(failure);

		assertThatException().isThrownBy(() -> executor.execute(update(ORDERS))).isSameAs(failure);
	}

	@Test // GH-4823
	void shouldUseTheConfiguredDatabaseAndCollection() {

		MongoDatabase counters = mock(MongoDatabase.class);
		when(dbFactory.getMongoDatabase("counters")).thenReturn(counters);
		when(counters.getCollection("__seq")).thenReturn(collection);

		executor.execute(advance(SequenceDefinition.sequence("orders", it -> it.database("counters").collection("__seq"))));

		verify(collection).findOneAndUpdate(eq(FILTER), eq(UPDATE), any(FindOneAndUpdateOptions.class));
	}

	@Test // GH-4823
	void shouldNotRunOutsideTheTransactionOnAFactoryBoundToOne() {

		when(dbFactory.isTransactionActive()).thenReturn(true);

		SequenceDefinition transactional = SequenceDefinition.sequence("orders", it -> it.transactional(true));

		assertThatExceptionOfType(InvalidDataAccessApiUsageException.class)
				.isThrownBy(() -> executor.execute(advance(ORDERS)));
		assertThatExceptionOfType(InvalidDataAccessApiUsageException.class)
				.isThrownBy(() -> executor.execute(ensure(transactional)));
		assertThatExceptionOfType(InvalidDataAccessApiUsageException.class)
				.isThrownBy(() -> executor.execute(read(transactional, true)));

		executor.execute(advance(transactional));
		verify(collection).findOneAndUpdate(eq(FILTER), eq(UPDATE), any(FindOneAndUpdateOptions.class));
	}

	@Test // GH-4823
	void shouldReadInsideTheTransactionUnlessAskedNotTo() {

		when(dbFactory.isTransactionActive()).thenReturn(true);

		SequenceDefinition transactional = SequenceDefinition.sequence("orders", it -> it.transactional(true));
		FindIterable<Document> found = mock(FindIterable.class);
		when(collection.find(any(Bson.class))).thenReturn(found);

		executor.execute(read(transactional, false));

		assertThatExceptionOfType(InvalidDataAccessApiUsageException.class)
				.isThrownBy(() -> executor.execute(read(transactional, true)));
		verify(collection).find(FILTER);
	}

	@Test // GH-4823
	void shouldRejectInvalidArguments() {

		assertThatIllegalArgumentException().isThrownBy(() -> new DefaultSequenceExecutor(null));
		assertThatIllegalArgumentException().isThrownBy(() -> executor.execute(null));
	}

	@Test // GH-4823
	void updateShouldAnswerOnlyWhenItChangedADocument() {

		UpdateResult result = mock(UpdateResult.class);
		when(collection.updateOne(any(Bson.class), any(Bson.class))).thenReturn(result);

		when(result.getModifiedCount()).thenReturn(1L);
		assertThat(executor.execute(update(ORDERS))).isNotNull();

		when(result.getModifiedCount()).thenReturn(0L);
		assertThat(executor.execute(update(ORDERS))).isNull();
	}

	private static SequenceRequest ensure(SequenceDefinition definition) {
		return SequenceRequests.ensure(definition, FILTER, UPDATE, RULES);
	}

	private static SequenceRequest advance(SequenceDefinition definition) {
		return SequenceRequests.advance(definition, FILTER, UPDATE, PROJECTION);
	}

	private static SequenceRequest read(SequenceDefinition definition, boolean outsideTransaction) {
		return SequenceRequests.read(definition, FILTER, outsideTransaction);
	}

	private static SequenceRequest update(SequenceDefinition definition) {
		return SequenceRequests.update(definition, FILTER, new Document("$unset", new Document("value", "")));
	}
}
