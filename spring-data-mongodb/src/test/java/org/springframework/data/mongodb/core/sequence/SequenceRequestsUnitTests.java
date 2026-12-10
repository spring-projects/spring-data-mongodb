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

import java.util.List;

import org.bson.Document;
import org.junit.jupiter.api.Test;

/**
 * Unit tests for {@link SequenceRequests} and {@link SequenceRequest}.
 *
 * @author Christoph Strobl
 */
class SequenceRequestsUnitTests {

	private static final SequenceDefinition ORDERS = SequenceDefinition.sequence("orders",
			it -> it.startWith(100).incrementBy(5));

	private final SequenceRequests requests = SequenceRequests.requests(ORDERS);

	@Test // GH-4823
	void shouldLookUpTheSequenceById() {

		assertThat(requests.read().filter()).isEqualTo(new Document("_id", "orders"));
		assertThat(requests.ensure().filter()).isEqualTo(new Document("_id", "orders"));
		assertThat(requests.reset().filter()).isEqualTo(new Document("_id", "orders"));
		assertThat(requests.advance(1).filter()).isEqualTo(Document.parse("""
				{ _id : 'orders', _config : { $exists : true },
				  $or : [ { value : { $exists : false } }, { value : { $type : [ 'int', 'long' ] } } ] }
				"""));
	}

	@Test // GH-4823
	void ensureShouldWriteRulesOnlyWhereMissing() {

		SequenceRequests.PipelineRequest ensure = SequenceRequests
				.requests(SequenceDefinition.sequence("orders", it -> it.startWith(100).incrementBy(5))).ensure();

		assertThat(ensure.pipeline()).containsExactly(Document.parse(
				"""
						{ $set : {
							_config : { $ifNull : [ '$_config', { $literal : { valueField : 'value', startValue : NumberLong(100), increment : NumberLong(5) } } ] } } }
						"""));
		assertThat(ensure.projection()).isEqualTo(Document.parse("{ _id : 0, _config : 1 }"));
	}

	@Test // GH-4823
	void advanceShouldCountByTheStoredRules() {

		assertThat(requests.advance(3).pipeline()).containsExactly(Document.parse("""
				{ $set : { value : { $toLong : { $cond : [
					{ $ne : [ { $type : '$value' }, 'missing' ] },
					{ $add : [ '$value', { $multiply : [ '$_config.increment', 3 ] } ] },
					{ $add : [ '$_config.startValue', { $multiply : [ '$_config.increment', 2 ] } ] } ] } } } }
				"""));
	}

	@Test // GH-4823
	void advanceShouldReadBackTheRulesOnlyForABlockOfValues() {

		assertThat(requests.advance(1).projection()).isEqualTo(Document.parse("{ _id : 0, value : 1 }"));
		assertThat(requests.advance(2).projection()).isEqualTo(Document.parse("{ _id : 0, value : 1, _config : 1 }"));
		assertThat(requests.advance(1)).isSameAs(requests.advance(1));
	}

	@Test // GH-4823
	void shouldAdvanceAndResetTheConfiguredValueField() {

		SequenceRequests seq = SequenceRequests.requests(SequenceDefinition.sequence("orders", it -> it.valueField("seq")));

		assertThat(seq.advance(1).pipeline().get(0).get("$set", Document.class)).containsOnlyKeys("seq");
		assertThat(seq.advance(1).projection()).isEqualTo(Document.parse("{ _id : 0, seq : 1 }"));
		assertThat(seq.reset().update()).isEqualTo(Document.parse("{ $unset : { seq : '' } }"));
		assertThat(seq.reset(7).update()).isEqualTo(Document.parse("{ $set : { seq : NumberLong(7) } }"));
	}

	@Test // GH-4823
	void shouldTellReadsInsideFromReadsOutsideTheTransaction() {

		assertThat(requests.read().type()).isEqualTo(SequenceRequest.SequenceRequestType.READ);
		assertThat(requests.readOutsideTransaction().type())
				.isEqualTo(SequenceRequest.SequenceRequestType.READ_OUTSIDE_TRANSACTION);
		assertThat(SequenceRequest.SequenceRequestType.READ.mayJoinTransaction()).isTrue();
		assertThat(SequenceRequest.SequenceRequestType.READ_OUTSIDE_TRANSACTION.mayJoinTransaction()).isFalse();
	}

	@Test // GH-4823
	void shouldCarryOnlyThePayloadItsTypeNeeds() {

		assertThat((SequenceRequest) requests.ensure()).isInstanceOf(SequenceRequests.PipelineRequest.class)
				.extracting(SequenceRequest::type).isEqualTo(SequenceRequest.SequenceRequestType.ENSURE);
		assertThat((SequenceRequest) requests.advance(1)).isInstanceOf(SequenceRequests.PipelineRequest.class)
				.extracting(SequenceRequest::type).isEqualTo(SequenceRequest.SequenceRequestType.ADVANCE);
		assertThat((SequenceRequest) requests.read()).isInstanceOf(SequenceRequests.ReadRequest.class)
				.extracting(SequenceRequest::type).isEqualTo(SequenceRequest.SequenceRequestType.READ);
		assertThat((SequenceRequest) requests.reset()).isInstanceOf(SequenceRequests.UpdateRequest.class)
				.extracting(SequenceRequest::type).isEqualTo(SequenceRequest.SequenceRequestType.UPDATE);
	}

	@Test // GH-4823
	void shouldRejectATypeThatDoesNotFitTheShapeItCarries() {

		Document filter = new Document("_id", "orders");
		List<Document> update = List.of(new Document("$set", new Document("value", 1)));

		assertThatIllegalArgumentException()
				.isThrownBy(() -> new SequenceRequests.PipelineRequest(SequenceRequest.SequenceRequestType.READ, ORDERS, filter,
						update, filter));
		assertThatIllegalArgumentException()
				.isThrownBy(() -> new SequenceRequests.ReadRequest(SequenceRequest.SequenceRequestType.ENSURE, ORDERS, filter));
	}

	@Test // GH-4823
	void shouldRejectIncompleteRequests() {

		Document filter = new Document("_id", "orders");
		List<Document> update = List.of(new Document("$set", new Document("value", 1)));

		assertThatIllegalArgumentException().isThrownBy(() -> SequenceRequests.requests(null));
		assertThatIllegalArgumentException().isThrownBy(() -> SequenceRequests.ensure(null, filter, update, filter));
		assertThatIllegalArgumentException().isThrownBy(() -> SequenceRequests.ensure(ORDERS, filter, List.of(), filter));
		assertThatIllegalArgumentException().isThrownBy(() -> SequenceRequests.advance(ORDERS, null, update, filter));
		assertThatIllegalArgumentException().isThrownBy(() -> SequenceRequests.advance(ORDERS, filter, update, null));
		assertThatIllegalArgumentException().isThrownBy(() -> SequenceRequests.read(ORDERS, null, false));
		assertThatIllegalArgumentException().isThrownBy(() -> SequenceRequests.update(ORDERS, filter, null));
	}
}
