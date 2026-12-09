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

import java.util.function.Supplier;

import org.bson.Document;
import org.jspecify.annotations.Nullable;
import org.springframework.dao.InvalidDataAccessApiUsageException;
import org.springframework.dao.support.PersistenceExceptionTranslator;
import org.springframework.data.mongodb.MongoDatabaseFactory;
import org.springframework.data.mongodb.MongoDatabaseUtils;
import org.springframework.data.mongodb.SessionSynchronization;
import org.springframework.util.Assert;

import com.mongodb.ErrorCategory;
import com.mongodb.MongoServerException;
import com.mongodb.ReadPreference;
import com.mongodb.WriteConcern;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.ReturnDocument;

/**
 * Runs sequence requests as single {@code findAndModify} and {@code update} commands against the collection the
 * {@link SequenceDefinition} names.
 * <p>
 * Requests mus be at least {@link WriteConcern#ACKNOWLEDGED} and always run against the primary.
 *
 * @author Jeongkyun An
 * @author Christoph Strobl
 * @since 5.3
 */
class DefaultSequenceExecutor implements SequenceExecutor {

	private static final String TX_IN_PROGRESS_EXCEPTION_MSG = "MongoDatabaseFactory is bound to an active transaction; sequences need a factory that is not bound to a session";

	private final MongoDatabaseFactory dbFactory;
	private final PersistenceExceptionTranslator exceptionTranslator;

	/**
	 * @param dbFactory must not be {@literal null}.
	 */
	DefaultSequenceExecutor(MongoDatabaseFactory dbFactory) {

		Assert.notNull(dbFactory, "MongoDatabaseFactory must not be null");

		this.dbFactory = dbFactory;
		this.exceptionTranslator = dbFactory.getExceptionTranslator();
	}

	@Override
	public @Nullable SequenceResponse execute(SequenceRequest request) {

		Assert.notNull(request, "Request must not be null");

		Document read = switch (request.type()) {
			case ENSURE -> ensure((SequenceRequests.PipelineRequest) request);
			case ADVANCE -> advance((SequenceRequests.PipelineRequest) request);
			case READ, READ_OUTSIDE_TRANSACTION -> read(request);
			case UPDATE -> update((SequenceRequests.UpdateRequest) request);
		};

		return read != null ? new SequenceResponse(request.definition(), read) : null;
	}

	private @Nullable Document ensure(SequenceRequests.PipelineRequest request) {

		FindOneAndUpdateOptions options = new FindOneAndUpdateOptions().upsert(true).returnDocument(ReturnDocument.AFTER)
				.projection(request.projection());

		return execute(() -> {

			MongoCollection<Document> collection = getCollection(request);

			try {
				return collection.findOneAndUpdate(request.filter(), request.pipeline(), options);
			} catch (MongoServerException ex) {

				if (ErrorCategory.fromErrorCode(ex.getCode()) != ErrorCategory.DUPLICATE_KEY) {
					throw ex;
				}

				return collection.findOneAndUpdate(request.filter(), request.pipeline(), options);
			}
		});
	}

	private @Nullable Document advance(SequenceRequests.PipelineRequest request) {

		FindOneAndUpdateOptions options = new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER)
				.projection(request.projection());

		return execute(() -> getCollection(request).findOneAndUpdate(request.filter(), request.pipeline(), options));
	}

	private @Nullable Document read(SequenceRequest request) {
		return execute(() -> getCollection(request).find(request.filter()).first());
	}

	private @Nullable Document update(SequenceRequests.UpdateRequest request) {

		boolean modified = execute(
				() -> getCollection(request).updateOne(request.filter(), request.update()).getModifiedCount() > 0);

		// nothing is read back, an empty document only tells the caller a document was changed
		return modified ? new Document() : null;
	}

	private MongoCollection<Document> getCollection(SequenceRequest request) {

		SequenceConfiguration configuration = request.definition().getConfiguration();
		boolean joinTransaction = request.type().mayJoinTransaction() && configuration.isTransactional();

		if (!joinTransaction && dbFactory.isTransactionActive()) {
			throw new InvalidDataAccessApiUsageException(TX_IN_PROGRESS_EXCEPTION_MSG);
		}

		SessionSynchronization synchronization = joinTransaction ? SessionSynchronization.ON_ACTUAL_TRANSACTION
				: SessionSynchronization.NEVER;

		MongoCollection<Document> collection = MongoDatabaseUtils
				.getDatabase(configuration.getDatabaseName(), dbFactory, synchronization)
				.getCollection(configuration.getCollectionName()).withReadPreference(ReadPreference.primary());

		return collection.getWriteConcern().isAcknowledged() ? collection
				: collection.withWriteConcern(WriteConcern.ACKNOWLEDGED);
	}

	private <T extends @Nullable Object> T execute(Supplier<T> action) {

		try {
			return action.get();
		} catch (RuntimeException ex) {

			RuntimeException translated = exceptionTranslator.translateExceptionIfPossible(ex);
			throw translated != null ? translated : ex;
		}
	}
}
