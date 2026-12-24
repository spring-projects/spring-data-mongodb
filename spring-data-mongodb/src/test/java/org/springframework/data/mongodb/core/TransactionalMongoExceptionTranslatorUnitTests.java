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
import static org.mockito.Mockito.*;

import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

import org.bson.BsonDocument;
import org.bson.BsonInvalidOperationException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import org.springframework.core.retry.RetryPolicy;
import org.springframework.dao.ConcurrencyFailureException;
import org.springframework.dao.DataAccessException;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.dao.InvalidDataAccessApiUsageException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.dao.support.PersistenceExceptionTranslator;
import org.springframework.data.mongodb.BulkOperationException;
import org.springframework.data.mongodb.ClientSessionException;
import org.springframework.data.mongodb.TransientClientSessionException;
import org.springframework.data.mongodb.TransientMongoDbException;
import org.springframework.data.mongodb.UncategorizedMongoDbException;

import com.mongodb.MongoBulkWriteException;
import com.mongodb.MongoCommandException;
import com.mongodb.MongoException;
import com.mongodb.MongoSocketReadException;
import com.mongodb.MongoTimeoutException;
import com.mongodb.MongoWriteException;
import com.mongodb.ServerAddress;
import com.mongodb.WriteError;
import com.mongodb.bulk.BulkWriteError;
import com.mongodb.bulk.BulkWriteResult;

/**
 * Unit tests for {@link TransactionalMongoExceptionTranslator}.
 *
 * @author Doyeon Lee
 */
class TransactionalMongoExceptionTranslatorUnitTests {

	private final TransactionalMongoExceptionTranslator translator = new TransactionalMongoExceptionTranslator();

	@ParameterizedTest // GH-5150
	@MethodSource("transactionErrors")
	void wrapsStandardTranslationOnlyForTransientTransactions(MongoException source,
			Class<? extends DataAccessException> expectedType, Class<? extends TransientDataAccessException> wrapper) {

		assertThat(translator.translateExceptionIfPossible(source)).isExactlyInstanceOf(expectedType)
				.hasCauseReference(source);

		source.addLabel(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL);

		assertThat(MongoExceptionTranslator.DEFAULT_EXCEPTION_TRANSLATOR.translateExceptionIfPossible(source))
				.isExactlyInstanceOf(expectedType).hasCauseReference(source);
		assertThat(translator.translateExceptionIfPossible(source)).isExactlyInstanceOf(wrapper)
				.hasMessage(source.getMessage()).cause().isExactlyInstanceOf(expectedType).hasCauseReference(source);
		assertThat(source.hasErrorLabel(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL)).isTrue();
	}

	static Stream<Arguments> transactionErrors() {

		ServerAddress address = new ServerAddress();

		return Stream.of(
				Arguments.of(new MongoCommandException(BsonDocument.parse("{ code: 112, errmsg: 'WriteConflict' }"), address),
						DataIntegrityViolationException.class, ConcurrencyFailureException.class),
				Arguments.of(new MongoWriteException(new WriteError(112, "WriteConflict", new BsonDocument()), address),
						DataIntegrityViolationException.class, ConcurrencyFailureException.class),
				Arguments.of(new MongoException(112, "WriteConflict"), DataIntegrityViolationException.class,
						ConcurrencyFailureException.class),
				Arguments.of(new MongoSocketReadException("Read failed", address), DataAccessResourceFailureException.class,
						TransientMongoDbException.class),
				Arguments.of(new MongoTimeoutException("Server selection timed out"), DataAccessResourceFailureException.class,
						TransientMongoDbException.class),
				Arguments.of(new MongoException(24, "LockTimeout"), UncategorizedMongoDbException.class,
						TransientMongoDbException.class),
				Arguments.of(new MongoException(267, "PreparedTransactionInProgress"), UncategorizedMongoDbException.class,
						TransientMongoDbException.class),
				Arguments.of(new MongoException(11000, "DuplicateKey"), DuplicateKeyException.class,
						TransientMongoDbException.class));
	}

	@Test // GH-5150
	void preservesBulkWriteDetailsAndUsesOnlyTopLevelLabels() {

		BulkWriteError error = new BulkWriteError(112, "WriteConflict", new BsonDocument(), 0);
		MongoBulkWriteException source = new MongoBulkWriteException(BulkWriteResult.unacknowledged(), List.of(error), null,
				new ServerAddress(), Set.of());

		assertThat(translator.translateExceptionIfPossible(source)).isInstanceOf(BulkOperationException.class)
				.hasCauseReference(source);

		source.addLabel(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL);

		assertThat(translator.translateExceptionIfPossible(source)).isExactlyInstanceOf(TransientMongoDbException.class)
				.cause().isInstanceOfSatisfying(BulkOperationException.class, bulk -> {
					assertThat(bulk).hasCauseReference(source);
					assertThat(bulk.getErrors()).containsExactly(error);
					assertThat(bulk.getResult()).isSameAs(source.getWriteResult());
				});
	}

	@Test // GH-5150
	void doesNotWrapTransientSessionFailureAgain() {

		MongoException source = new MongoException(251, "NoSuchTransaction");
		source.addLabel(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL);

		assertThat(translator.translateExceptionIfPossible(source)).isInstanceOf(TransientClientSessionException.class)
				.hasCauseReference(source);
	}

	@ParameterizedTest // GH-5150
	@ValueSource(booleans = { false, true })
	void unknownCommitResultDoesNotTriggerTransactionRetryForSessionErrors(boolean alsoTransient) {

		MongoException source = new MongoException(251, "NoSuchTransaction");
		source.addLabel(MongoException.UNKNOWN_TRANSACTION_COMMIT_RESULT_LABEL);
		if (alsoTransient) {
			source.addLabel(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL);
		}

		assertThat(MongoExceptionTranslator.DEFAULT_EXCEPTION_TRANSLATOR.translateExceptionIfPossible(source))
				.isInstanceOf(TransientClientSessionException.class);

		DataAccessException translated = translator.translateExceptionIfPossible(source);
		assertThat(translated).isExactlyInstanceOf(ClientSessionException.class).hasCauseReference(source);
		assertThat(RetryPolicy.builder().includes(TransientDataAccessException.class).build().shouldRetry(translated))
				.isFalse();
	}

	@Test // GH-5150
	void wrapsCustomTranslationOnce() {

		MongoException source = new MongoException(112, "WriteConflict");
		source.addLabel(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL);
		DataAccessException custom = new DataAccessResourceFailureException("Custom message", source);
		PersistenceExceptionTranslator delegate = mock(PersistenceExceptionTranslator.class);
		when(delegate.translateExceptionIfPossible(source)).thenReturn(custom);

		TransactionalMongoExceptionTranslator translator = new TransactionalMongoExceptionTranslator(delegate);

		assertThat(translator.translateExceptionIfPossible(source)).isInstanceOf(ConcurrencyFailureException.class)
				.hasMessage("Custom message").hasCauseReference(custom);
		verify(delegate).translateExceptionIfPossible(source);
	}

	@Test // GH-5150
	void respectsDelegateDecliningOrAlreadyTranslatingTransientFailure() {

		MongoException source = new MongoException(112, "WriteConflict");
		source.addLabel(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL);
		ConcurrencyFailureException custom = new ConcurrencyFailureException("Custom message", source);

		assertThat(new TransactionalMongoExceptionTranslator(ex -> null).translateExceptionIfPossible(source)).isNull();
		assertThat(new TransactionalMongoExceptionTranslator(ex -> custom).translateExceptionIfPossible(source))
				.isSameAs(custom);
	}

	@Test // GH-5150
	void doesNotTreatRetryableWritesAsTransientTransactions() {

		MongoException source = new MongoException(112, "WriteConflict");
		source.addLabel("RetryableWriteError");

		assertThat(translator.translateExceptionIfPossible(source))
				.isExactlyInstanceOf(DataIntegrityViolationException.class).hasCauseReference(source);
	}

	@Test // GH-5150
	void unknownCommitResultTakesPrecedenceOverTransientTransactionError() {

		MongoException source = new MongoException(112, "WriteConflict");
		source.addLabel(MongoException.UNKNOWN_TRANSACTION_COMMIT_RESULT_LABEL);

		assertThat(translator.translateExceptionIfPossible(source))
				.isExactlyInstanceOf(DataIntegrityViolationException.class).hasCauseReference(source);

		source.addLabel(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL);

		assertThat(translator.translateExceptionIfPossible(source))
				.isExactlyInstanceOf(DataIntegrityViolationException.class).hasCauseReference(source);
	}

	@Test // GH-5150
	void leavesUserExceptionWithLabeledCauseUntranslated() {

		MongoException cause = new MongoException(112, "WriteConflict");
		cause.addLabel(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL);

		assertThat(translator.translateExceptionIfPossible(new RuntimeException(cause))).isNull();
	}

	@Test // GH-5150
	void propagatesExceptionsThrownDuringTranslation() {

		BsonInvalidOperationException source = new BsonInvalidOperationException("Invalid operation");

		assertThatExceptionOfType(InvalidDataAccessApiUsageException.class)
				.isThrownBy(() -> translator.translateExceptionIfPossible(source)).withCause(source);
	}
}
