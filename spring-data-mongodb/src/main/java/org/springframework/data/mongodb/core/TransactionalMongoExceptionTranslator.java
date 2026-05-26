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

import org.jspecify.annotations.Nullable;
import org.springframework.dao.ConcurrencyFailureException;
import org.springframework.dao.DataAccessException;

import com.mongodb.MongoException;

/**
 * {@link MongoExceptionTranslator} that signals failures after which the entire transaction can be retried. Any failure
 * labeled {@link MongoException#TRANSIENT_TRANSACTION_ERROR_LABEL TransientTransactionError} is wrapped in a
 * {@link ConcurrencyFailureException} that retains the regular translation as its cause.
 * <p>
 * Failures labeled {@link MongoException#UNKNOWN_TRANSACTION_COMMIT_RESULT_LABEL UnknownTransactionCommitResult} are
 * not considered transient, even if they carry both labels: The transaction may have been committed, so running it
 * again could apply its changes twice.
 *
 * @author Seonwoo Jung
 * @since 5.3
 * @see org.springframework.data.mongodb.MongoTransactionManager#setExceptionTranslator
 * @see org.springframework.data.mongodb.ReactiveMongoTransactionManager#setExceptionTranslator
 */
public class TransactionalMongoExceptionTranslator extends MongoExceptionTranslator {

	@Override
	public @Nullable DataAccessException translateExceptionIfPossible(RuntimeException ex) {

		// Bulk operations translate their failures before they reach the translator.
		DataAccessException translated = ex instanceof DataAccessException dataAccessException ? dataAccessException
				: super.translateExceptionIfPossible(ex);

		if (translated == null || translated instanceof ConcurrencyFailureException || !isTransientFailure(ex)) {
			return translated;
		}

		return new ConcurrencyFailureException(translated.getMessage(), translated);
	}

	@Override
	public boolean isTransientFailure(Exception e) {

		if (e instanceof MongoException mongoException
				&& mongoException.hasErrorLabel(MongoException.UNKNOWN_TRANSACTION_COMMIT_RESULT_LABEL)) {
			return false;
		}

		return super.isTransientFailure(e);
	}
}
