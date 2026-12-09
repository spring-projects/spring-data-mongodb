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

import java.util.Collection;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

import org.jspecify.annotations.Nullable;
import org.springframework.context.SmartLifecycle;
import org.springframework.data.mongodb.MongoDatabaseFactory;
import org.springframework.util.Assert;
import org.springframework.util.ConcurrentLruCache;
import org.springframework.util.ObjectUtils;

/**
 * Default {@link MongoSequenceManager} implementation.
 * <p>
 * Declared sequences are prepared and kept once up front. A name nobody declared is refused unless undeclared names are
 * allowed, in which case it is served with {@link SequenceConfiguration default configuration}.
 * <p>
 * Declared sequences are created, or held against what is stored, when this instance {@link #start() starts} - which a
 * container does early while starting its context, failing the context if a sequence is stored to count differently.
 *
 * @author Jeongkyun An
 * @author Christoph Strobl
 * @since 5.3
 */
class DefaultMongoSequenceManager implements MongoSequenceManager, SmartLifecycle {

	static final int DEFAULT_UNDECLARED_CACHE_SIZE = 256;

	private final SequenceExecutor executor;
	private final SequenceConfiguration defaults;
	private final boolean serveOnlyDeclaredSequences;
	private final boolean autoStartup;

	private final Map<String, DefaultMongoSequence> declaredSequences;
	private final Map<String, DefaultMongoSequence> createdSequences = new ConcurrentHashMap<>();
	private final ConcurrentLruCache<String, DefaultMongoSequence> undeclaredSequences;

	private final Object creationMonitor = new Object();

	private volatile boolean running;
	private volatile boolean sealed;

	/**
	 * @param definitions the sequences to declare, must not be {@literal null} and must not name one twice.
	 * @param defaults the configuration a name nobody declared is served from, must not be {@literal null}.
	 * @param executor runs the requests, must not be {@literal null}.
	 * @param serveOnlyDeclaredSequences whether to refuse a name nobody declared.
	 * @param undeclaredCacheSize how many undeclared sequences to keep prepared, must be greater than zero.
	 * @param autoStartup whether a container starts this instance when its context has started.
	 */
	DefaultMongoSequenceManager(Collection<SequenceDefinition> definitions, SequenceConfiguration defaults,
			SequenceExecutor executor, boolean serveOnlyDeclaredSequences, int undeclaredCacheSize, boolean autoStartup) {

		Assert.notNull(definitions, "Sequence definitions must not be null");
		Assert.notNull(defaults, "Default SequenceConfiguration must not be null");
		Assert.notNull(executor, "SequenceExecutor must not be null");
		Assert.isTrue(undeclaredCacheSize > 0,
				() -> "Undeclared cache size must be positive, but was: " + undeclaredCacheSize);

		this.executor = executor;
		this.defaults = defaults;
		this.serveOnlyDeclaredSequences = serveOnlyDeclaredSequences;
		this.autoStartup = autoStartup;

		Map<String, DefaultMongoSequence> prepared = new LinkedHashMap<>(definitions.size());

		for (SequenceDefinition definition : definitions) {

			Assert.notNull(definition, "Sequence definitions must not contain null");

			DefaultMongoSequence previous = prepared.putIfAbsent(definition.getName(),
					new DefaultMongoSequence(definition, executor, true));

			if (previous != null) {
				throw new IllegalArgumentException("Sequence [%s] is declared more than once".formatted(definition.getName()));
			}
		}

		this.declaredSequences = Collections.unmodifiableMap(prepared);
		this.undeclaredSequences = new ConcurrentLruCache<>(undeclaredCacheSize,
				name -> new DefaultMongoSequence(SequenceDefinition.sequence(name, defaults), executor, false));
	}

	/**
	 * Start putting together sequences backed by the given factory.
	 *
	 * @param dbFactory must not be {@literal null}.
	 * @see MongoSequenceManager#configure(MongoDatabaseFactory, java.util.function.Consumer)
	 */
	static SequenceManagerConfigurationAdapter builder(MongoDatabaseFactory dbFactory) {

		Assert.notNull(dbFactory, "MongoDatabaseFactory must not be null");

		return new SequenceManagerConfigurationAdapter(new DefaultSequenceExecutor(dbFactory));
	}

	static SequenceManagerConfigurationAdapter builder(SequenceExecutor executor) {
		return new SequenceManagerConfigurationAdapter(executor);
	}

	@Override
	public DefaultMongoSequence sequence(String name) {
		return lookup(name);
	}

	@Override
	public void createSequence(SequenceDefinition definition) {

		Assert.notNull(definition, "SequenceDefinition must not be null");

		synchronized (creationMonitor) {

			Assert.state(!sealed, "Sequences are sealed; no further sequence can be created");

			DefaultMongoSequence registered = registered(definition.getName());

			if (registered != null) {

				assertSameSequence(registered.getDefinition(), definition);
				registered.ensure();
				return;
			}

			if (!serveOnlyDeclaredSequences
					&& !DefaultMongoSequence.configuredInSameCollection(defaults, definition.getConfiguration())) {
				throw new IllegalArgumentException("Sequence [%s] may already be served from [%s] and cannot be created in [%s]"
						.formatted(definition.getName(), location(defaults), location(definition.getConfiguration())));
			}

			DefaultMongoSequence sequence = new DefaultMongoSequence(definition, executor, true);
			sequence.ensure();

			createdSequences.put(definition.getName(), sequence);
		}
	}

	@Override
	public @Nullable Long currentValue(String name) {
		return lookup(name).currentValue();
	}

	@Override
	public boolean resetSequence(String name) {
		return lookup(name).reset();
	}

	@Override
	public boolean resetSequence(String name, long value) {
		return lookup(name).reset(value);
	}

	@Override
	public void ensureDeclaredSequences() {

		SequenceDefinitionMismatchException failure = null;

		for (DefaultMongoSequence sequence : declaredSequences.values()) {
			try {
				sequence.ensure();
			} catch (SequenceDefinitionMismatchException ex) {
				if (failure == null) {
					failure = ex;
				} else {
					failure.addSuppressed(ex);
				}
			} catch (RuntimeException ex) {
				if (failure != null) {
					ex.addSuppressed(failure);
				}
				throw ex;
			}
		}

		if (failure != null) {
			throw failure;
		}
	}

	/**
	 * Verifies the declared sequences, failing the start - and with it the context - if one disagrees with what is
	 * stored.
	 *
	 * @see #ensureDeclaredSequences()
	 */
	@Override
	public void start() {

		ensureDeclaredSequences();
		running = true;
	}

	@Override
	public void stop() {
		running = false;
	}

	@Override
	public boolean isRunning() {
		return running;
	}

	@Override
	public int getPhase() {
		return Integer.MIN_VALUE; // start early - fail early, right?
	}

	@Override
	public boolean isAutoStartup() {
		return autoStartup;
	}

	@Override
	public void seal() {

		synchronized (creationMonitor) {
			this.sealed = true;
		}
	}

	@Override
	public boolean isSealed() {
		return sealed;
	}

	/**
	 * The sequence a name resolves to, declared or served from the defaults.
	 *
	 * @throws NoSuchSequenceException if the name was not declared and undeclared names are not allowed.
	 */
	private DefaultMongoSequence lookup(String name) {

		Assert.hasText(name, "Sequence name must not be null or empty");

		DefaultMongoSequence sequence = registered(name);

		if (sequence != null) {
			return sequence;
		}

		if (serveOnlyDeclaredSequences || sealed) {
			throw new NoSuchSequenceException(name);
		}

		return undeclaredSequences.get(name);
	}

	/**
	 * The sequence a name is already set up as, declared or created, or {@literal null} if it is neither.
	 */
	private @Nullable DefaultMongoSequence registered(String name) {

		DefaultMongoSequence sequence = declaredSequences.get(name);

		return sequence != null ? sequence : createdSequences.get(name);
	}

	/**
	 * @throws SequenceDefinitionMismatchException if the requested definition counts differently to the one the name is
	 *           already set up as.
	 * @throws IllegalArgumentException if it points the name at another sequence altogether.
	 */
	private static void assertSameSequence(SequenceDefinition registered, SequenceDefinition requested) {

		SequenceConfiguration current = registered.getConfiguration();
		SequenceConfiguration wanted = requested.getConfiguration();

		if (!DefaultMongoSequence.countAlike(current, wanted)) {
			throw new SequenceDefinitionMismatchException(requested, registered);
		}

		if (!DefaultMongoSequence.configuredInSameCollection(current, wanted)) {

			throw new IllegalArgumentException("Sequence [%s] is set up in [%s] and cannot be created in [%s]"
					.formatted(requested.getName(), location(current), location(wanted)));
		}
	}

	private static String location(SequenceConfiguration configuration) {

		String database = configuration.getDatabaseName();

		return database != null ? database + "." + configuration.getCollectionName() : configuration.getCollectionName();
	}

}
