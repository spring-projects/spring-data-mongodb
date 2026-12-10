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

import org.bson.Document;
import org.springframework.util.Assert;

/**
 * The requests operating on the document of one sequence, laid out as:
 *
 * <pre>
 * { "_id": "invoices", "value": NumberLong(1040), "_config": { "valueField": "value", "startValue": NumberLong(1000), "increment": NumberLong(10) } }
 * </pre>
 *
 * The counting rules, including the field the value is kept in, live in {@code _config}. A sequence counts by what is
 * stored there, so it counts the same way whoever increments it.
 *
 * @author Christoph Strobl
 * @since 5.3
 * @see SequenceResponse
 */
class SequenceRequests {

	static final String ID_FIELD = "_id";
	static final String CONFIG_FIELD = "_config";
	static final String VALUE_FIELD_FIELD = "valueField";
	static final String START_VALUE_FIELD = "startValue";
	static final String INCREMENT_FIELD = "increment";

	private final SequenceDefinition definition;
	private final Document filter;
	private final Document advanceFilter;
	private final PipelineRequest singleValueAdvance;

	/**
	 * @param definition the sequence the requests are for, must not be {@literal null}. Requests handing out or resetting
	 *          values need the definition as stored.
	 */
	private SequenceRequests(SequenceDefinition definition) {

		Assert.notNull(definition, "SequenceDefinition must not be null");

		this.definition = definition;
		this.filter = new Document(ID_FIELD, definition.getName());
		this.advanceFilter = advanceFilter(definition);
		this.singleValueAdvance = advance(definition, advanceFilter, 1);
	}

	static SequenceRequests requests(SequenceDefinition definition) {
		return new SequenceRequests(definition);
	}

	SequenceDefinition definition() {
		return definition;
	}

	/**
	 * The upsert creating the sequence: writes the counting rules where the document has none, and leaves whatever it
	 * already has alone. Taking over an existing counter document therefore adds the rules to it without touching its
	 * value.
	 */
	PipelineRequest ensure() {

		SequenceConfiguration configuration = definition.getConfiguration();
		Document rules = new Document(VALUE_FIELD_FIELD, configuration.getValueField())
				.append(START_VALUE_FIELD, configuration.getStartValue()).append(INCREMENT_FIELD, configuration.getIncrement());

		Document set = new Document(CONFIG_FIELD, keepOrSet(CONFIG_FIELD, rules));

		return SequenceRequests.ensure(definition, filter, List.of(new Document("$set", set)),
				new Document(ID_FIELD, 0).append(CONFIG_FIELD, 1));
	}

	/**
	 * The update handing out the next {@code count} values, counting by the stored rules: the end of the first block
	 * while the document holds no value yet, {@code count} steps up from the current one after that.
	 * <p>
	 * It only matches a document that carries counting rules and an integer value, if any, so an advance never runs
	 * against a document it could not count exactly. It reads back the value, and for a block of values the counting
	 * rules it is counted back by.
	 */
	PipelineRequest advance(int count) {
		return count == 1 ? singleValueAdvance : advance(definition, advanceFilter, count);
	}

	ReadRequest read() {
		return SequenceRequests.read(definition, filter, false);
	}

	ReadRequest readOutsideTransaction() {
		return SequenceRequests.read(definition, filter, true);
	}

	/**
	 * Wind the sequence back so that the next value is its start value again.
	 */
	UpdateRequest reset() {
		return SequenceRequests.update(definition, filter,
				new Document("$unset", new Document(definition.getConfiguration().getValueField(), "")));
	}

	/**
	 * Wind the sequence to the given value, so that the next value is one increment past it.
	 */
	UpdateRequest reset(long value) {
		return SequenceRequests.update(definition, filter,
				new Document("$set", new Document(definition.getConfiguration().getValueField(), value)));
	}

	private static Document advanceFilter(SequenceDefinition definition) {

		String valueField = definition.getConfiguration().getValueField();

		return new Document(ID_FIELD, definition.getName()).append(CONFIG_FIELD, new Document("$exists", true))
				.append("$or", List.of(new Document(valueField, new Document("$exists", false)),
						new Document(valueField, new Document("$type", List.of("int", "long")))));
	}

	private static PipelineRequest advance(SequenceDefinition definition, Document filter, int count) {

		String valueField = definition.getConfiguration().getValueField();
		String increment = configRef(INCREMENT_FIELD);

		Document step = new Document("$multiply", List.of(increment, count));
		Document firstBlockEnd = new Document("$add",
				List.of(configRef(START_VALUE_FIELD), new Document("$multiply", List.of(increment, count - 1))));
		Document next = new Document("$cond",
				List.of(exists(valueField), new Document("$add", List.of(fieldRef(valueField), step)), firstBlockEnd));

		Document projection = new Document(ID_FIELD, 0).append(valueField, 1);

		if (count > 1) {
			projection.append(CONFIG_FIELD, 1);
		}

		return SequenceRequests.advance(definition, filter,
				List.of(new Document("$set", new Document(valueField, new Document("$toLong", next)))), projection);
	}

	private static Document keepOrSet(String field, Object value) {
		return new Document("$ifNull", List.of(fieldRef(field), new Document("$literal", value)));
	}

	private static Document exists(String field) {
		return new Document("$ne", List.of(new Document("$type", fieldRef(field)), "missing"));
	}

	private static String fieldRef(String field) {
		return "$" + field;
	}

	private static String configRef(String field) {
		return "$" + CONFIG_FIELD + "." + field;
	}

	/**
	 * Create the request creating the sequence if it does not exist yet.
	 */
	static PipelineRequest ensure(SequenceDefinition definition, Document filter, List<Document> pipeline,
			Document projection) {
		return new PipelineRequest(SequenceRequest.SequenceRequestType.ENSURE, definition, filter, pipeline, projection);
	}

	/**
	 * Create the request handing out values.
	 */
	static PipelineRequest advance(SequenceDefinition definition, Document filter, List<Document> pipeline,
			Document projection) {
		return new PipelineRequest(SequenceRequest.SequenceRequestType.ADVANCE, definition, filter, pipeline, projection);
	}

	/**
	 * Create the request reading the sequence document, optionally from outside an ongoing transaction.
	 */
	static ReadRequest read(SequenceDefinition definition, Document filter, boolean outsideTransaction) {
		return new ReadRequest(outsideTransaction ? SequenceRequest.SequenceRequestType.READ_OUTSIDE_TRANSACTION
				: SequenceRequest.SequenceRequestType.READ, definition, filter);
	}

	/**
	 * Create the request applying a plain update to an existing sequence document.
	 */
	static UpdateRequest update(SequenceDefinition definition, Document filter, Document update) {
		return new UpdateRequest(definition, filter, update);
	}

	/**
	 * A {@link SequenceRequest} changing the sequence document by an update pipeline, reading back what the projection
	 * asks for.
	 *
	 * @author Christoph Strobl
	 * @since 5.3
	 */
	record PipelineRequest(SequenceRequestType type, SequenceDefinition definition, Document filter,
			List<Document> pipeline, Document projection) implements SequenceRequest {

		PipelineRequest {

			Assert.notNull(type, "SequenceRequestType must not be null");
			Assert.isTrue(type == SequenceRequestType.ENSURE || type == SequenceRequestType.ADVANCE,
					() -> "%s does not run an update pipeline".formatted(type));
			Assert.notNull(definition, "SequenceDefinition must not be null");
			Assert.notNull(filter, "Filter must not be null");
			Assert.notEmpty(pipeline, "Pipeline must not be null or empty");
			Assert.notNull(projection, "Projection must not be null");
		}
	}

	/**
	 * A {@link SequenceRequest} reading the sequence document without changing it.
	 *
	 * @author Christoph Strobl
	 * @since 5.3
	 */
	record ReadRequest(SequenceRequestType type, SequenceDefinition definition,
			Document filter) implements SequenceRequest {

		ReadRequest {

			Assert.notNull(type, "SequenceRequestType must not be null");
			Assert.isTrue(type == SequenceRequestType.READ || type == SequenceRequestType.READ_OUTSIDE_TRANSACTION,
					() -> "%s does not read the sequence document".formatted(type));
			Assert.notNull(definition, "SequenceDefinition must not be null");
			Assert.notNull(filter, "Filter must not be null");
		}
	}

	/**
	 * A {@link SequenceRequest} applying a plain update to an existing sequence document, creating nothing and reading
	 * nothing back.
	 *
	 * @author Christoph Strobl
	 * @since 5.3
	 */
	record UpdateRequest(SequenceDefinition definition, Document filter, Document update) implements SequenceRequest {

		UpdateRequest {

			Assert.notNull(definition, "SequenceDefinition must not be null");
			Assert.notNull(filter, "Filter must not be null");
			Assert.notNull(update, "Update must not be null");
		}

		@Override
		public SequenceRequestType type() {
			return SequenceRequestType.UPDATE;
		}
	}
}
