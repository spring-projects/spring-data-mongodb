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

import java.util.List;
import java.util.function.Function;

import org.jspecify.annotations.Nullable;
import org.springframework.dao.InvalidDataAccessResourceUsageException;
import org.springframework.util.Assert;

import com.mongodb.MongoServerException;
import org.springframework.util.ObjectUtils;

/**
 * Default {@link MongoSequence} implementation, using a {@link SequenceExecutor} to obtain values.
 *
 * @author Christoph Strobl
 * @author Jeongkyun An
 * @since 5.3
 */
class DefaultMongoSequence implements MongoSequence {

	private static final int CONVERSION_FAILURE_ERROR_CODE = 241;

	private final SequenceRequests requests;
	private final SequenceExecutor executor;
	private final boolean declared;

	private volatile @Nullable SequenceRequests storedRequests;

	/**
	 * @param definition must not be {@literal null}.
	 * @param executor must not be {@literal null}.
	 * @param declared whether the counting rules were declared and must match what is stored, or come from the
	 *          defaults and give way to it.
	 */
	DefaultMongoSequence(SequenceDefinition definition, SequenceExecutor executor, boolean declared) {

		Assert.notNull(definition, "SequenceDefinition must not be null");
		Assert.notNull(executor, "SequenceExecutor must not be null");

		this.requests = SequenceRequests.requests(definition);
		this.executor = executor;
		this.declared = declared;
	}

	@Override
	public String getName() {
		return getDefinition().getName();
	}

	@Override
	public Long nextValue() {
		return advance(1).value();
	}

	@Override
	public List<Long> nextValues(int n) {

		Assert.isTrue(n > 0 && n <= MongoSequence.MAX_BATCH_SIZE,
				() -> "Count must be in range [1-%s], but was: %s".formatted(MongoSequence.MAX_BATCH_SIZE, n));

		return n == 1 ? List.of(nextValue()) : advance(n).values(n);
	}

	/**
	 * Create the sequence if it does not exist yet. A declared sequence is then held against what is stored; one
	 * served from the defaults counts by whatever is stored.
	 *
	 * @throws SequenceDefinitionMismatchException if a declared sequence is stored to count differently.
	 */
	void ensure() {
		this.storedRequests = createOrVerify();
	}

	private SequenceRequests createOrVerify() {

		SequenceDefinition definition = getDefinition();
		SequenceResponse created = executor.execute(requests.ensure());

		if (created == null) {
			throw new InvalidDataAccessResourceUsageException(
					"Sequence '%s' could not be created".formatted(definition.getName()));
		}

		SequenceDefinition storedDefinition = created.storedDefinition();

		if (declared && !countAlike(definition.getConfiguration(), storedDefinition.getConfiguration())) {
			throw new SequenceDefinitionMismatchException(definition, storedDefinition);
		}

		return storedDefinition == definition ? requests : SequenceRequests.requests(storedDefinition);
	}

	static boolean countAlike(SequenceConfiguration cfg1, SequenceConfiguration cfg2) {

		return cfg1.getValueField().equals(cfg2.getValueField()) && cfg1.getStartValue() == cfg2.getStartValue()
				&& cfg1.getIncrement() == cfg2.getIncrement();
	}

	static boolean configuredInSameCollection(SequenceConfiguration cfg1, SequenceConfiguration cfg2) {

		return ObjectUtils.nullSafeEquals(cfg1.getDatabaseName(), cfg2.getDatabaseName())
				&& cfg1.getCollectionName().equals(cfg2.getCollectionName());
	}

	/**
	 * Read the value last handed out, as stored now.
	 *
	 * @return the value, or {@literal null} if the sequence does not exist or has not handed out a value yet.
	 */
	@Nullable
	Long currentValue() {

		SequenceResponse stored = readCreated();

		return stored != null ? stored.currentValue() : null;
	}

	/**
	 * Wind the sequence back so that the next value is its start value again.
	 *
	 * @return {@literal true} if the stored sequence was changed.
	 */
	boolean reset() {
		return reset(SequenceRequests::reset);
	}

	/**
	 * Wind the sequence to the given value, so that the next value is one increment past it.
	 *
	 * @return {@literal true} if the stored sequence was changed.
	 */
	boolean reset(long value) {
		return reset(it -> it.reset(value));
	}

	private boolean reset(Function<SequenceRequests, SequenceRequest> update) {

		SequenceResponse stored = readCreated();

		return stored != null
				&& executor.execute(update.apply(SequenceRequests.requests(stored.storedDefinition()))) != null;
	}

	/**
	 * The stored sequence document, or {@literal null} if there is none or it carries no counting rules yet.
	 */
	private @Nullable SequenceResponse readCreated() {

		SequenceResponse stored = executor.execute(requests.read());

		return stored != null && stored.hasCountingRules() ? stored : null;
	}

	SequenceDefinition getDefinition() {
		return requests.definition();
	}

	private SequenceRequests storedRequests() {

		SequenceRequests storedRequests = this.storedRequests;

		if (storedRequests == null) {
			storedRequests = createOrVerify();
			this.storedRequests = storedRequests;
		}

		return storedRequests;
	}

	private SequenceResponse advance(int count) {

		SequenceResponse updated;

		try {
			updated = executor.execute(storedRequests().advance(count));
		} catch (RuntimeException ex) {

			if (!isConversionFailure(ex)) {
				throw ex;
			}

			ArithmeticException overflow = new ArithmeticException(
					"Sequence '%s' would run past Long.MAX_VALUE".formatted(getName()));
			overflow.initCause(ex);
			throw overflow;
		}

		if (updated != null) {
			return updated;
		}

		SequenceDefinition definition = getDefinition();
		SequenceResponse stored = executor.execute(requests.read());

		if (stored == null) {

			if (definition.getConfiguration().isTransactional()
					&& executor.execute(requests.readOutsideTransaction()) != null) {
				throw new SequenceNotVisibleException(definition.getName());
			}

			throw new InvalidDataAccessResourceUsageException(
					"Sequence '%s' no longer exists in %s; it is not recreated so that values are not handed out twice"
							.formatted(definition.getName(), definition.getConfiguration().getCollectionName()));
		}

		stored.currentValue();

		throw new InvalidDataAccessResourceUsageException("Sequence '%s' could not be advanced".formatted(getName()));
	}

	private static boolean isConversionFailure(Throwable ex) {

		for (Throwable current = ex; current != null; current = current.getCause()) {
			if (current instanceof MongoServerException serverException
					&& serverException.getCode() == CONVERSION_FAILURE_ERROR_CODE) {
				return true;
			}
			if (current.getCause() == current) {
				break;
			}
		}

		return false;
	}

	@Override
	public String toString() {
		return "MongoSequence[%s]".formatted(getName());
	}
}
