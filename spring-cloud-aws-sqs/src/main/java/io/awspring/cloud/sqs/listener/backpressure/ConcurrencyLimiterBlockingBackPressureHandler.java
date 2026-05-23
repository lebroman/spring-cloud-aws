/*
 * Copyright 2013-2022 the original author or authors.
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
package io.awspring.cloud.sqs.listener.backpressure;

import io.awspring.cloud.sqs.listener.IdentifiableContainerComponent;
import io.awspring.cloud.sqs.listener.source.PollingMessageSource;
import java.time.Duration;
import java.util.Arrays;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.util.Assert;

/**
 * A blocking {@link BackPressureHandler} that limits concurrency using a {@link Semaphore}. Suitable for scenarios
 * requiring strict control over the number of concurrently processed messages.
 *
 * <p>
 * Designed to be used stand-alone or in conjunction with other {@link BackPressureHandler}s within a
 * {@link CompositeBackPressureHandler}.
 *
 * <p>
 * This handler builds on the original <a href=
 * "https://github.com/awspring/spring-cloud-aws/blob/v3.4.0/spring-cloud-aws-sqs/src/main/java/io/awspring/cloud/sqs/listener/SemaphoreBackPressureHandler.java">
 * SemaphoreBackPressureHandler</a>, separating specific responsibilities into a more modular form and enabling
 * composition with other handlers as part of an extensible backpressure strategy.
 *
 * @see PollingMessageSource
 * @see BackPressureHandlerFactories
 * @see CompositeBackPressureHandler
 *
 * @author Loïc Rouchon
 * @author Tomaz Fernandes
 *
 * @since 4.0.0
 */
public class ConcurrencyLimiterBlockingBackPressureHandler
		implements BatchAwareBackPressureHandler, IdentifiableContainerComponent {

	private static final Logger logger = LoggerFactory.getLogger(ConcurrencyLimiterBlockingBackPressureHandler.class);

	private final ResizableSemaphore semaphore;

	private volatile int batchSize;

	private volatile int totalPermits;

	private final Duration acquireTimeout;

	private String id = getClass().getSimpleName();

	private ConcurrencyLimiterBlockingBackPressureHandler(Builder builder) {
		this.batchSize = builder.batchSize;
		this.totalPermits = builder.totalPermits;
		this.acquireTimeout = builder.acquireTimeout;
		logger.debug(
				"ConcurrencyLimiterBlockingBackPressureHandler created with configuration "
						+ "totalPermits: {}, batchSize: {}, acquireTimeout: {}",
				this.totalPermits, this.batchSize, this.acquireTimeout);
		this.semaphore = new ResizableSemaphore(totalPermits);
	}

	public static Builder builder() {
		return new Builder();
	}

	@Override
	public void setId(String id) {
		this.id = id;
	}

	@Override
	public String getId() {
		return this.id;
	}

	@Override
	public int requestBatch() throws InterruptedException {
		return request(this.batchSize);
	}

	@Override
	public int request(int amount) throws InterruptedException {
		int acquiredPermits = tryAcquire(amount, this.acquireTimeout);
		if (acquiredPermits > 0) {
			return acquiredPermits;
		}
		int availablePermits = Math.min(this.semaphore.availablePermits(), amount);
		if (availablePermits > 0) {
			return tryAcquire(availablePermits, this.acquireTimeout);
		}
		return 0;
	}

	private int tryAcquire(int amount, Duration duration) throws InterruptedException {
		if (this.semaphore.tryAcquire(amount, duration.toMillis(), TimeUnit.MILLISECONDS)) {
			logger.debug("[{}] Acquired {} permits ({} / {} available)", this.id, amount,
					this.semaphore.availablePermits(), this.totalPermits);
			return amount;
		}
		return 0;
	}

	@Override
	public void release(int amount, ReleaseReason reason) {
		// Cap the release so that available permits never exceed totalPermits.
		// This absorbs "excess" in-flight permits that were outstanding during a resize-down
		// where not all permits could be reclaimed immediately.
		synchronized (this) {
			int currentAvailable = this.semaphore.availablePermits();
			int toRelease = Math.min(amount, this.totalPermits - currentAvailable);
			if (toRelease > 0) {
				this.semaphore.release(toRelease);
			}
		}
		logger.debug("[{}] Released {} permits ({}) ({} / {} available)", this.id, amount, reason,
				this.semaphore.availablePermits(), this.totalPermits);
	}

	@Override
	public boolean drain(Duration timeout) {
		logger.debug("[{}] Waiting for up to {} for approx. {} permits to be released", this.id, timeout,
				this.totalPermits - this.semaphore.availablePermits());
		try {
			return tryAcquire(this.totalPermits, timeout) > 0;
		}
		catch (InterruptedException e) {
			Thread.currentThread().interrupt();
			logger.debug("[{}] Draining interrupted", this.id);
			return false;
		}
	}

	/**
	 * Resize the concurrency limit and batch size of this handler at runtime.
	 * <p>
	 * <strong>Increasing</strong> {@code maxConcurrentMessages}: additional permits are released immediately, so new
	 * polls can start right away.
	 * <p>
	 * <strong>Decreasing</strong> {@code maxConcurrentMessages}: excess permits are removed from the semaphore. If more
	 * messages are currently in-flight than the new limit, the reduction is capped at the number of currently available
	 * (unused) permits so that in-flight processing is never interrupted.
	 * @param maxConcurrentMessages the new total permit count (must be &gt; 0 and &ge; {@code maxMessagesPerPoll}).
	 * @param maxMessagesPerPoll the new batch size for each poll request (must be &gt; 0).
	 */
	@Override
	public void resize(int maxConcurrentMessages, int maxMessagesPerPoll) {
		Assert.isTrue(maxConcurrentMessages > 0, "maxConcurrentMessages must be greater than zero");
		Assert.isTrue(maxMessagesPerPoll > 0, "maxMessagesPerPoll must be greater than zero");
		Assert.isTrue(maxConcurrentMessages >= maxMessagesPerPoll,
				"maxConcurrentMessages must be >= maxMessagesPerPoll");
		synchronized (this) {
			int previous = this.totalPermits;
			this.totalPermits = maxConcurrentMessages;
			this.batchSize = maxMessagesPerPoll;
			if (maxConcurrentMessages > previous) {
				int delta = maxConcurrentMessages - previous;
				this.semaphore.release(delta);
				logger.debug("[{}] Concurrency increased from {} to {}: released {} permits", this.id, previous,
						maxConcurrentMessages, delta);
			}
			else if (maxConcurrentMessages < previous) {
				int desired = previous - maxConcurrentMessages;
				int reduced = this.semaphore.tryReducePermits(desired);
				logger.debug("[{}] Concurrency decreased from {} to {}: reduced {} permits (requested {})", this.id,
						previous, maxConcurrentMessages, reduced, desired);
			}
		}
	}

	public static class Builder {

		private int batchSize;

		private int totalPermits;

		private Duration acquireTimeout;

		public Builder batchSize(int batchSize) {
			this.batchSize = batchSize;
			return this;
		}

		public Builder totalPermits(int totalPermits) {
			this.totalPermits = totalPermits;
			return this;
		}

		public Builder acquireTimeout(Duration acquireTimeout) {
			this.acquireTimeout = acquireTimeout;
			return this;
		}

		public ConcurrencyLimiterBlockingBackPressureHandler build() {
			Assert.noNullElements(Arrays.asList(this.batchSize, this.totalPermits, this.acquireTimeout),
					"Missing configuration");
			Assert.isTrue(this.batchSize > 0, "The batch size must be greater than 0");
			Assert.isTrue(this.totalPermits >= this.batchSize, "Total permits must be greater than the batch size");
			return new ConcurrencyLimiterBlockingBackPressureHandler(this);
		}
	}

	/**
	 * A {@link Semaphore} subclass that exposes {@link #tryReducePermits(int)} as a public method, returning the actual
	 * number of permits removed (capped at available permits to avoid going negative when messages are in-flight).
	 */
	static final class ResizableSemaphore extends Semaphore {

		ResizableSemaphore(int permits) {
			super(permits);
		}

		/**
		 * Reduces the available permits by up to {@code reduction}. The reduction is capped at the number of currently
		 * available permits so that in-flight messages (which have already acquired permits) are never interrupted.
		 * @param reduction the desired number of permits to remove.
		 * @return the actual number of permits removed.
		 */
		public int tryReducePermits(int reduction) {
			int actual = Math.min(reduction, availablePermits());
			if (actual > 0) {
				super.reducePermits(actual);
			}
			return actual;
		}
	}
}
