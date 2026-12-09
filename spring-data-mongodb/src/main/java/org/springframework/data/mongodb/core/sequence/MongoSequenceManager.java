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

import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.function.Consumer;

import org.jspecify.annotations.Nullable;
import org.springframework.context.SmartLifecycle;
import org.springframework.data.mongodb.MongoDatabaseFactory;
import org.springframework.data.mongodb.core.sequence.SequenceConfiguration.SequenceConfigurationAdapter;
import org.springframework.util.Assert;

/**
 * Operational view on {@link MongoSequences}.
 * <p>
 * {@link MongoSequenceManager} should not be shared unless needed. Prefer wiring {@link MongoSequences} to keep
 * management operations hidden.
 *
 * @author Christoph Strobl
 * @since 5.3
 */
public interface MongoSequenceManager extends MongoSequences {

	/**
	 * Put together sequences backed by the given factory, declared and served the way the configurer says.
	 *
	 * <pre class="code">
	 * MongoSequenceManager sequences = MongoSequenceManager.configure(dbFactory,
	 * 		it -&gt; it.defaults(defaults -&gt; defaults.collection("__sequences")).sequence("orders").sequence("invoices",
	 * 				invoices -&gt; invoices.startWith(1000).increment(10)));
	 * </pre>
	 *
	 * @param dbFactory must not be {@literal null}.
	 * @param configurer must not be {@literal null}.
	 * @return new instance of {@link MongoSequenceManager}, never {@literal null}.
	 * @throws IllegalArgumentException if a name is declared more than once.
	 */
	static MongoSequenceManager configure(MongoDatabaseFactory dbFactory,
			Consumer<SequenceManagerConfigurationAdapter> configurer) {

		Assert.notNull(dbFactory, "MongoDatabaseFactory must not be null");
		Assert.notNull(configurer, "Configurer must not be null");

		SequenceManagerConfigurationAdapter adapter = new SequenceManagerConfigurationAdapter(
				new DefaultSequenceExecutor(dbFactory));
		configurer.accept(adapter);

		return adapter.build();
	}

	/**
	 * Create the sequence the definition describes, or check that the stored one counts the same way. Does nothing if the
	 * sequence already exists with the same counting rules.
	 *
	 * @param definition must not be {@literal null}.
	 * @throws IllegalArgumentException if the name is already set up as a sequence living elsewhere.
	 * @throws SequenceDefinitionMismatchException if the sequence is stored, or already set up, to count differently. A
	 *           name that was not set up before does not resolve in that case.
	 * @throws IllegalStateException if the sequences served are {@link #seal() sealed}.
	 */
	void createSequence(SequenceDefinition definition);

	/**
	 * Read the value a sequence last handed out, without consuming one.
	 *
	 * @param name must not be {@literal null} or empty.
	 * @return the current value, or {@literal null} if the sequence has not handed out a value yet.
	 * @throws NoSuchSequenceException if the name was not declared and undeclared names are not allowed.
	 */
	@Nullable
	Long currentValue(String name);

	/**
	 * Wind a sequence back so that the next value is its start value again.
	 *
	 * @param name must not be {@literal null} or empty.
	 * @return {@literal true} if a stored sequence was changed, {@literal false} if there was nothing to wind back.
	 * @throws NoSuchSequenceException if the name was not declared and undeclared names are not allowed.
	 */
	boolean resetSequence(String name);

	/**
	 * Wind a sequence to the given value.
	 *
	 * @param name must not be {@literal null} or empty.
	 * @param value the value to treat as last handed out.
	 * @return {@literal true} if a stored sequence was changed.
	 * @throws NoSuchSequenceException if the name was not declared and undeclared names are not allowed.
	 */
	boolean resetSequence(String name, long value);

	/**
	 * Create every declared sequence that does not exist yet and hold the others against what is stored.
	 *
	 * @throws SequenceDefinitionMismatchException if a declared sequence is stored to count differently, with any further
	 *           ones attached as suppressed.
	 */
	void ensureDeclaredSequences();

	/**
	 * Freeze the sequences this instance serves.
	 */
	void seal();

	/**
	 * @return {@literal true} if the sequences this instance serves are frozen.
	 * @see #seal()
	 */
	boolean isSealed();

	/**
	 * Collects the sequences and the settings they are cut from.
	 *
	 * @author Christoph Strobl
	 * @since 5.3
	 * @see MongoSequenceManager#configure(MongoDatabaseFactory, Consumer)
	 */
	class SequenceManagerConfigurationAdapter {

		private final SequenceExecutor executor;
		private final List<SequenceDeclaration> declarations = new ArrayList<>();
		private final List<SequenceDefinition> definitions = new ArrayList<>();

		private SequenceConfiguration defaults = SequenceConfiguration.defaultConfiguration();
		private boolean declaredOnly = true;
		private int undeclaredCacheSize = DefaultMongoSequenceManager.DEFAULT_UNDECLARED_CACHE_SIZE;
		private boolean autoStartup = true;

		SequenceManagerConfigurationAdapter(SequenceExecutor executor) {

			Assert.notNull(executor, "SequenceExecutor must not be null");
			this.executor = executor;
		}

		/**
		 * The settings every sequence declared by name is cut from, and that a name nobody declared is served from where
		 * {@link #declaredOnly(boolean) declaredOnly} is turned off.
		 *
		 * @param defaults must not be {@literal null}.
		 */
		public SequenceManagerConfigurationAdapter sequenceDefaults(SequenceConfiguration defaults) {

			Assert.notNull(defaults, "Default SequenceConfiguration must not be null");

			this.defaults = defaults;
			return this;
		}

		/**
		 * The settings every sequence declared by name is cut from, departing from the current ones in the ways the
		 * customizer says.
		 *
		 * @param customizer must not be {@literal null}.
		 */
		public SequenceManagerConfigurationAdapter sequenceDefaults(Consumer<SequenceConfigurationAdapter> customizer) {

			Assert.notNull(customizer, "Customizer must not be null");

			SequenceConfigurationAdapter adapter = new SequenceConfigurationAdapter(this.defaults);
			customizer.accept(adapter);

			return this.sequenceDefaults(adapter.build());
		}

		/**
		 * Declare a sequence counting the way {@link #sequenceDefaults(SequenceConfiguration)} says.
		 *
		 * @param name must not be {@literal null} or empty. Declaring a name twice fails.
		 */
		public SequenceManagerConfigurationAdapter sequence(String name) {
			return sequence(name, it -> {});
		}

		/**
		 * Declare a sequence departing from {@link #sequenceDefaults(SequenceConfiguration)} in the ways the customizer
		 * says.
		 *
		 * @param name must not be {@literal null} or empty. Declaring a name twice fails.
		 * @param customizer must not be {@literal null}.
		 */
		public SequenceManagerConfigurationAdapter sequence(String name,
				Consumer<SequenceConfigurationAdapter> customizer) {

			Assert.notNull(customizer, "Customizer must not be null");

			this.declarations.add(new SequenceDeclaration(name, customizer));
			return this;
		}

		/**
		 * Declare a sequence described in full. The definition stands on its own, so
		 * {@link #sequenceDefaults(SequenceConfiguration)} does not apply to it.
		 *
		 * @param definition must not be {@literal null}. Declaring a name twice fails.
		 */
		public SequenceManagerConfigurationAdapter sequence(SequenceDefinition definition) {

			Assert.notNull(definition, "SequenceDefinition must not be null");

			this.definitions.add(definition);
			return this;
		}

		/**
		 * Declare sequences described in full, for example {@link SequenceDefinition} beans.
		 *
		 * @param definitions must not be {@literal null}.
		 */
		public SequenceManagerConfigurationAdapter sequences(Collection<SequenceDefinition> definitions) {

			Assert.notNull(definitions, "Sequence definitions must not be null");

			this.definitions.addAll(definitions);
			return this;
		}

		/**
		 * Serve only the sequences that were declared, or {@link MongoSequenceManager#createSequence(SequenceDefinition)
		 * created} since, rather than bringing one into being for any name asked for. On by default, so a name nobody set
		 * up is reported rather than quietly counted from the defaults.
		 * <p>
		 * Turn it off to have a name create its sequence as it is first used. Anything reaching a name then creates a
		 * sequence, so keep names that come from data away from it.
		 *
		 * @see NoSuchSequenceException
		 */
		public SequenceManagerConfigurationAdapter declaredOnly(boolean declaredOnly) {

			this.declaredOnly = declaredOnly;
			return this;
		}

		/**
		 * How many sequences nobody declared to keep prepared at a time. Defaults to {@code 256} and only applies with
		 * {@link #declaredOnly(boolean) declaredOnly} turned off.
		 *
		 * @param undeclaredCacheSize must be greater than zero.
		 */
		public SequenceManagerConfigurationAdapter managementCacheSize(int undeclaredCacheSize) {

			Assert.isTrue(undeclaredCacheSize > 0,
					() -> "Undeclared cache size must be positive, but was: " + undeclaredCacheSize);

			this.undeclaredCacheSize = undeclaredCacheSize;
			return this;
		}

		/**
		 * Whether a container creates the declared sequences, or holds them against what is stored, once its context has
		 * started. Defaults to {@literal true}.
		 * <p>
		 * Turning this off leaves the declarations in place but takes the round trips out of startup: a declared sequence
		 * is then created, or held against what is stored, on first use. Take this where startup must not reach the server,
		 * and call {@link MongoSequenceManager#ensureDeclaredSequences()} to do it at a moment of your choosing instead.
		 *
		 * @see SmartLifecycle#isAutoStartup()
		 */
		public SequenceManagerConfigurationAdapter autoStartup(boolean autoStartup) {

			this.autoStartup = autoStartup;
			return this;
		}

		DefaultMongoSequenceManager build() {

			List<SequenceDefinition> all = new ArrayList<>(declarations.size() + definitions.size());

			declarations.forEach(it -> all.add(SequenceDefinition.sequence(it.name(), defaults, it.customizer())));
			all.addAll(definitions);

			return new DefaultMongoSequenceManager(all, defaults, executor, declaredOnly, undeclaredCacheSize, autoStartup);
		}

		private record SequenceDeclaration(String name, Consumer<SequenceConfigurationAdapter> customizer) {
		}
	}
}
