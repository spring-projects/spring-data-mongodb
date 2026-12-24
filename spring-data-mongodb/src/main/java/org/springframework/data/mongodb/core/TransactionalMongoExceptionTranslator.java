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
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.dao.TransientDataAccessException;
import org.springframework.dao.support.PersistenceExceptionTranslator;
import org.springframework.data.mongodb.BulkOperationException;
import org.springframework.data.mongodb.ClientSessionException;
import org.springframework.data.mongodb.TransientClientSessionException;
import org.springframework.data.mongodb.TransientMongoDbException;
import org.springframework.util.Assert;

import com.mongodb.MongoBulkWriteException;
import com.mongodb.MongoException;

/**
 * Exposes errors labeled {@code TransientTransactionError} as {@link TransientDataAccessException transient failures}.
 * Preserves an already transient translation. Otherwise, wraps the translated exception in a
 * {@link ConcurrencyFailureException} for write conflicts or a {@link TransientMongoDbException} for other failures.
 * <p>
 * An {@code UnknownTransactionCommitResult} label takes precedence because only the commit should be retried when its
 * outcome is unknown. This translator does not perform retries or intercept transaction manager commits.
 *
 * @author Doyeon Lee
 * @since 5.3
 * @see SimpleMongoClientDatabaseFactory#setExceptionTranslator(PersistenceExceptionTranslator)
 * @see SimpleReactiveMongoDatabaseFactory#setExceptionTranslator(PersistenceExceptionTranslator)
 */
public final class TransactionalMongoExceptionTranslator implements PersistenceExceptionTranslator {

	private static final int WRITE_CONFLICT = 112;

	private final PersistenceExceptionTranslator delegate;

	/**
	 * Create a translator using the default {@link MongoExceptionTranslator}.
	 */
	public TransactionalMongoExceptionTranslator() {
		this(MongoExceptionTranslator.DEFAULT_EXCEPTION_TRANSLATOR);
	}

	/**
	 * Create a translator that applies transaction labels to the result of the given translator.
	 *
	 * @param delegate must not be {@literal null}.
	 */
	public TransactionalMongoExceptionTranslator(PersistenceExceptionTranslator delegate) {

		Assert.notNull(delegate, "Delegate must not be null");
		this.delegate = delegate;
	}

	@Override
	public @Nullable DataAccessException translateExceptionIfPossible(RuntimeException ex) {

		DataAccessException translated = delegate.translateExceptionIfPossible(ex);

		if (ex instanceof MongoException source && translated != null) {
			return translateTransactionError(source, translated);
		}

		// DefaultBulkOperations translates bulk errors inside the collection callback.
		if (ex instanceof DataAccessException existing && existing.getCause() instanceof MongoBulkWriteException bulk
				&& (existing instanceof BulkOperationException || existing instanceof DataIntegrityViolationException)) {
			return translateTransactionError(bulk, translated != null ? translated : existing);
		}

		return translated;
	}

	private static DataAccessException translateTransactionError(MongoException source, DataAccessException translated) {

		if (source.hasErrorLabel(MongoException.UNKNOWN_TRANSACTION_COMMIT_RESULT_LABEL)) {
			// The default translator considers both transaction labels transient for session failures.
			return translated instanceof TransientClientSessionException
					? new ClientSessionException(translated.getMessage(), source)
					: translated;
		}

		if (translated instanceof TransientDataAccessException
				|| !source.hasErrorLabel(MongoException.TRANSIENT_TRANSACTION_ERROR_LABEL)) {
			return translated;
		}

		if (source.getCode() == WRITE_CONFLICT) {
			return new ConcurrencyFailureException(translated.getMessage(), translated);
		}

		String message = translated.getMessage();
		return new TransientMongoDbException(message != null ? message : "Transient transaction error", translated);
	}
}
