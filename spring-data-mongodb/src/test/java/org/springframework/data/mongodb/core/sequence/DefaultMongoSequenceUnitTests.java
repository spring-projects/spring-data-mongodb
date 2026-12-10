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

import java.util.concurrent.atomic.AtomicInteger;

import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.Document;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatcher;
import org.mockito.Captor;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.stubbing.Answer;
import org.springframework.dao.InvalidDataAccessResourceUsageException;
import org.springframework.data.mongodb.core.MongoExceptionTranslator;

import com.mongodb.MongoCommandException;
import com.mongodb.ServerAddress;

/**
 * Unit tests for {@link DefaultMongoSequence}.
 *
 * @author Jeongkyun An
 * @author Christoph Strobl
 */
@ExtendWith(MockitoExtension.class)
class DefaultMongoSequenceUnitTests {

	private static final SequenceDefinition ORDERS = SequenceDefinition.sequence("orders", it -> it.incrementBy(5));

	@Mock SequenceExecutor executor;

	@Captor ArgumentCaptor<SequenceRequest> request;

	@Test // GH-4823
	void shouldEnsureOnceAndThenOnlyAdvance() {

		when(executor.execute(ensuring())).thenAnswer(respond(stored(1, 5)));
		when(executor.execute(advancing())).thenAnswer(respond(new Document("value", 1L)))
				.thenAnswer(respond(new Document("value", 6L)));

		DefaultMongoSequence sequence = new DefaultMongoSequence(ORDERS, executor, true);

		assertThat(sequence.nextValue()).isEqualTo(1L);
		assertThat(sequence.nextValue()).isEqualTo(6L);

		verify(executor, times(1)).execute(ensuring());
		verify(executor, times(2)).execute(advancing());
	}

	@Test // GH-4823
	void shouldReadBackTheRulesOnlyForABlockOfValues() {

		when(executor.execute(ensuring())).thenAnswer(respond(stored(1, 5)));
		when(executor.execute(advancing())).thenAnswer(respond(new Document("value", 1L)))
				.thenAnswer(respond(stored(1, 5).append("value", 16L)));

		DefaultMongoSequence sequence = new DefaultMongoSequence(ORDERS, executor, true);

		assertThat(sequence.nextValues(1)).containsExactly(1L);
		assertThat(sequence.nextValues(3)).containsExactly(6L, 11L, 16L);

		verify(executor, times(3)).execute(request.capture());
		assertThat(request.getAllValues()).filteredOn(it -> it.type() == SequenceRequest.SequenceRequestType.ADVANCE)
				.extracting(it -> ((SequenceRequests.PipelineRequest) it).projection()).containsExactly(
						Document.parse("{ _id : 0, value : 1 }"), Document.parse("{ _id : 0, value : 1, _config : 1 }"));
	}

	@Test // GH-4823
	void declaredSequenceShouldRejectDifferentStoredRulesWithoutAdvancing() {

		when(executor.execute(ensuring())).thenAnswer(respond(stored(1, 10))).thenAnswer(respond(stored(7, 5)));

		assertThatExceptionOfType(SequenceDefinitionMismatchException.class)
				.isThrownBy(() -> new DefaultMongoSequence(ORDERS, executor, true).nextValue()).satisfies(ex -> {
					assertThat(ex.getSequenceName()).isEqualTo("orders");
				});

		verify(executor, never()).execute(advancing());
	}

	@Test // GH-4823
	void undeclaredSequenceShouldCountByTheStoredRules() {

		when(executor.execute(ensuring())).thenAnswer(respond(stored(1, 10)));
		when(executor.execute(argThat(advancing(it -> it.definition().getConfiguration().getIncrement() == 10))))
				.thenAnswer(respond(stored(1, 10).append("value", 30L)));

		assertThat(new DefaultMongoSequence(ORDERS, executor, false).nextValues(3)).containsExactly(10L, 20L, 30L);
	}

	@Test // GH-4823
	void undeclaredSequenceShouldCountTheStoredValueField() {

		when(executor.execute(ensuring())).thenAnswer(respond(stored("seq", 1, 5)));
		when(executor.execute(argThat(advancing(it -> it.definition().getConfiguration().getValueField().equals("seq")
				&& it.projection().equals(Document.parse("{ _id : 0, seq : 1 }"))))))
				.thenAnswer(respond(new Document("seq", 11L)));

		assertThat(new DefaultMongoSequence(ORDERS, executor, false).nextValue()).isEqualTo(11L);
	}

	@Test // GH-4823
	void declaredSequenceShouldRejectADifferentStoredValueField() {

		when(executor.execute(ensuring())).thenAnswer(respond(stored("seq", 1, 5)));

		assertThatExceptionOfType(SequenceDefinitionMismatchException.class)
				.isThrownBy(() -> new DefaultMongoSequence(ORDERS, executor, true).nextValue());
	}

	@Test // GH-4823
	void shouldReportAMissingSequenceRatherThanStartOver() {

		when(executor.execute(ensuring())).thenAnswer(respond(stored(1, 5)));

		DefaultMongoSequence sequence = new DefaultMongoSequence(ORDERS, executor, true);

		assertThatExceptionOfType(InvalidDataAccessResourceUsageException.class).isThrownBy(sequence::nextValue)
				.withMessageContaining("orders").withMessageContaining("no longer exists");

		verify(executor, times(1)).execute(ensuring());
		verify(executor, never()).execute(ofType(SequenceRequest.SequenceRequestType.READ_OUTSIDE_TRANSACTION));
	}

	@Test // GH-4823
	void transactionalSequenceShouldTellASequenceTheTransactionCannotSeeFromAMissingOne() {

		SequenceDefinition transactional = SequenceDefinition.sequence("orders", it -> it.transactional(true));

		when(executor.execute(ensuring())).thenAnswer(respond(stored(1, 1)));
		when(executor.execute(advancing())).thenReturn(null);

		AtomicInteger readsOutside = new AtomicInteger();
		when(executor.execute(reading())).thenAnswer(invocation -> {

			SequenceRequest request = invocation.getArgument(0);
			boolean visibleOutside = request.type() == SequenceRequest.SequenceRequestType.READ_OUTSIDE_TRANSACTION
					&& readsOutside.getAndIncrement() == 0;
			return visibleOutside ? new SequenceResponse(request.definition(), stored(1, 1)) : null;
		});

		DefaultMongoSequence sequence = new DefaultMongoSequence(transactional, executor, true);

		assertThatExceptionOfType(SequenceNotVisibleException.class).isThrownBy(sequence::nextValue);
		assertThatExceptionOfType(InvalidDataAccessResourceUsageException.class).isThrownBy(sequence::nextValue)
				.withMessageContaining("no longer exists");
	}

	@Test // GH-4823
	void shouldTranslateServerSideOverflow() {

		when(executor.execute(ensuring())).thenAnswer(respond(stored(1, 5)));
		when(executor.execute(advancing())).thenThrow(serverError(241));

		assertThatExceptionOfType(ArithmeticException.class)
				.isThrownBy(() -> new DefaultMongoSequence(ORDERS, executor, true).nextValue()).withMessageContaining("orders")
				.withCauseInstanceOf(MongoCommandException.class);
	}

	@Test // GH-4823
	void shouldRecogniseATranslatedServerSideOverflow() {

		when(executor.execute(ensuring())).thenAnswer(respond(stored(1, 5)));
		when(executor.execute(advancing())).thenThrow(
				MongoExceptionTranslator.DEFAULT_EXCEPTION_TRANSLATOR.translateExceptionIfPossible(serverError(241)));

		assertThatExceptionOfType(ArithmeticException.class)
				.isThrownBy(() -> new DefaultMongoSequence(ORDERS, executor, true).nextValue())
				.withRootCauseInstanceOf(MongoCommandException.class);
	}

	@Test // GH-4823
	void shouldPassOtherServerErrorsOn() {

		when(executor.execute(ensuring())).thenAnswer(respond(stored(1, 5)));
		when(executor.execute(advancing())).thenThrow(serverError(2));

		assertThatExceptionOfType(MongoCommandException.class)
				.isThrownBy(() -> new DefaultMongoSequence(ORDERS, executor, true).nextValue());
	}

	@Test // GH-4823
	void shouldMapAndFormatTheNextValue() {

		when(executor.execute(ensuring())).thenAnswer(respond(stored(1, 5)));
		when(executor.execute(advancing())).thenAnswer(respond(new Document("value", 42L)));

		DefaultMongoSequence sequence = new DefaultMongoSequence(ORDERS, executor, true);

		assertThat(sequence.nextFormatted("INV-%05d")).isEqualTo("INV-00042");
		assertThat(sequence.<Long> nextMapped(value -> value * 2)).isEqualTo(84L);
		assertThat(sequence.getName()).isEqualTo("orders");
	}

	@Test // GH-4823
	void shouldRejectInvalidArguments() {

		assertThatIllegalArgumentException().isThrownBy(() -> new DefaultMongoSequence(null, executor, true));
		assertThatIllegalArgumentException().isThrownBy(() -> new DefaultMongoSequence(ORDERS, null, true));
		assertThatIllegalArgumentException()
				.isThrownBy(() -> new DefaultMongoSequence(ORDERS, executor, true).nextValues(0));
		assertThatIllegalArgumentException().isThrownBy(
				() -> new DefaultMongoSequence(ORDERS, executor, true).nextValues(MongoSequence.MAX_BATCH_SIZE + 1));
	}

	/**
	 * Answers a request with the given document, as read for the definition the request was made for.
	 */
	static Answer<SequenceResponse> respond(Document document) {
		return invocation -> new SequenceResponse(invocation.<SequenceRequest> getArgument(0).definition(), document);
	}

	/**
	 * Matches a request of the given type.
	 */
	static SequenceRequest ofType(SequenceRequest.SequenceRequestType type) {
		return argThat(it -> it != null && it.type() == type);
	}

	static SequenceRequest ensuring() {
		return ofType(SequenceRequest.SequenceRequestType.ENSURE);
	}

	static SequenceRequest advancing() {
		return ofType(SequenceRequest.SequenceRequestType.ADVANCE);
	}

	static SequenceRequest updating() {
		return ofType(SequenceRequest.SequenceRequestType.UPDATE);
	}

	static SequenceRequest reading() {
		return argThat(it -> it != null && (it.type() == SequenceRequest.SequenceRequestType.READ
				|| it.type() == SequenceRequest.SequenceRequestType.READ_OUTSIDE_TRANSACTION));
	}

	/**
	 * Narrows a matcher for an {@link SequenceRequest.SequenceRequestType#ADVANCE} request, for use with
	 * {@link org.mockito.ArgumentMatchers#argThat(org.mockito.ArgumentMatcher)}.
	 */
	static ArgumentMatcher<SequenceRequest> advancing(ArgumentMatcher<SequenceRequests.PipelineRequest> matcher) {
		return it -> it instanceof SequenceRequests.PipelineRequest pipelined
				&& pipelined.type() == SequenceRequest.SequenceRequestType.ADVANCE && matcher.matches(pipelined);
	}

	static Document stored(long startValue, long increment) {
		return stored("value", startValue, increment);
	}

	static Document stored(String valueField, long startValue, long increment) {
		return new Document("_id", "orders").append("_config",
				new Document("valueField", valueField).append("startValue", startValue).append("increment", increment));
	}

	static MongoCommandException serverError(int code) {
		return new MongoCommandException(new BsonDocument("ok", new BsonInt32(0)).append("code", new BsonInt32(code))
				.append("errmsg", new BsonString("failed")), new ServerAddress());
	}
}
