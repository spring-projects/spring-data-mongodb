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

import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import org.springframework.dao.ConcurrencyFailureException;
import org.springframework.data.mongodb.BulkOperationException;
import org.springframework.data.mongodb.ClientSessionException;

import com.mongodb.MongoBulkWriteException;
import com.mongodb.MongoException;
import com.mongodb.MongoSocketException;
import com.mongodb.ServerAddress;
import com.mongodb.bulk.BulkWriteResult;

/**
 * Unit tests for {@link TransactionalMongoExceptionTranslator}.
 *
 * @author Seonwoo Jung
 */
class TransactionalMongoExceptionTranslatorUnitTests {

	TransactionalMongoExceptionTranslator translator = new TransactionalMongoExceptionTranslator();

	@ParameterizedTest // GH-5150
	@MethodSource("failures")
	void translatesTransientTransactionErrorToConcurrencyFailure(MongoException source) {

		source.addLabel(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL);

		assertThat(translator.translateExceptionIfPossible(source)).isInstanceOf(ConcurrencyFailureException.class)
				.hasRootCause(source);
	}

	@ParameterizedTest // GH-5150
	@MethodSource("failures")
	void retainsRegularTranslationWithoutLabel(MongoException source) {

		assertThat(translator.translateExceptionIfPossible(source))
				.hasSameClassAs(new MongoExceptionTranslator().translateExceptionIfPossible(source));
	}

	@Test // GH-5150
	void doesNotConsiderUnknownCommitResultTransient() {

		MongoException source = new MongoException(251, "NoSuchTransaction");
		source.addLabel(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL);
		source.addLabel(MongoException.UNKNOWN_TRANSACTION_COMMIT_RESULT_LABEL);

		assertThat(translator.translateExceptionIfPossible(source)).isInstanceOf(ClientSessionException.class);
	}

	@Test // GH-5150
	void translatesAlreadyTranslatedBulkFailureOnce() {

		MongoBulkWriteException source = new MongoBulkWriteException(BulkWriteResult.unacknowledged(), List.of(), null,
				new ServerAddress(), Set.of());
		source.addLabel(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL);
		BulkOperationException bulkFailure = new BulkOperationException("bulk", source);

		RuntimeException translated = translator.translateExceptionIfPossible(bulkFailure);

		assertThat(translated).isInstanceOf(ConcurrencyFailureException.class).hasCause(bulkFailure);
		assertThat(translator.translateExceptionIfPossible(translated)).isSameAs(translated);
	}

	@Test // GH-5150
	void doesNotTranslateUserException() {

		MongoException source = new MongoException(112, "WriteConflict");
		source.addLabel(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL);

		assertThat(translator.translateExceptionIfPossible(new IllegalArgumentException(source))).isNull();
	}

	static Stream<MongoException> failures() {
		return Stream.of(new MongoException(112, "WriteConflict"), new MongoException(251, "NoSuchTransaction"),
				new MongoException(50, "MaxTimeMSExpired"), new MongoSocketException("Connection reset", new ServerAddress()));
	}
}
