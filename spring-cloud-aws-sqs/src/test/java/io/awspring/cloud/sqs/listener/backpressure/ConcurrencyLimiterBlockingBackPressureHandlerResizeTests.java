/*
 * Copyright 2013-2025 the original author or authors.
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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link ConcurrencyLimiterBlockingBackPressureHandler#resize}.
 */
class ConcurrencyLimiterBlockingBackPressureHandlerResizeTests {

	private static ConcurrencyLimiterBlockingBackPressureHandler handler(int total, int batch) {
		return ConcurrencyLimiterBlockingBackPressureHandler.builder().totalPermits(total).batchSize(batch)
				.acquireTimeout(Duration.ofMillis(100)).build();
	}

	@Test
	void resize_increase_releasesExtraPermitsImmediately() throws InterruptedException {
		var h = handler(2, 1);
		// acquire all permits
		assertThat(h.request(2)).isEqualTo(2);

		h.resize(5, 2);

		// 3 new permits should now be available
		assertThat(h.request(3)).isEqualTo(3);
	}

	@Test
	void resize_decrease_reducesAvailablePermits() throws InterruptedException {
		var h = handler(10, 2);
		h.resize(4, 2);

		// only 4 permits available now
		assertThat(h.request(4)).isEqualTo(4);
		// 5th should not be obtainable
		assertThat(h.request(1)).isEqualTo(0);
	}

	@Test
	void resize_decreaseWithInFlight_capsReductionAtAvailablePermits() throws InterruptedException {
		var h = handler(10, 2);
		// hold 8 permits in-flight
		assertThat(h.request(8)).isEqualTo(8);

		// want to shrink to 4 — only 2 available permits can be removed immediately
		h.resize(4, 2);

		// after resize, no more permits should be obtainable (semaphore is at 0)
		assertThat(h.request(1)).isEqualTo(0);

		// releasing the 8 in-flight: release() caps at totalPermits(4) - available(0) = 4 returned to pool
		h.release(8, BackPressureHandler.ReleaseReason.PROCESSED);

		// now exactly 4 permits are available (totalPermits = 4)
		assertThat(h.request(4)).isEqualTo(4);
		assertThat(h.request(1)).isEqualTo(0);
	}

	@Test
	void resize_updatesBatchSize() throws InterruptedException {
		var h = handler(10, 2);
		h.resize(10, 5);
		// requestBatch should now return 5
		assertThat(h.requestBatch()).isEqualTo(5);
	}

	@Test
	void resize_invalidArgs_throwsIllegalArgumentException() {
		var h = handler(10, 2);
		assertThatThrownBy(() -> h.resize(0, 1)).isInstanceOf(IllegalArgumentException.class);
		assertThatThrownBy(() -> h.resize(5, 0)).isInstanceOf(IllegalArgumentException.class);
		assertThatThrownBy(() -> h.resize(2, 5)).isInstanceOf(IllegalArgumentException.class);
	}

	@Test
	void resize_noChange_isIdempotent() throws InterruptedException {
		var h = handler(5, 2);
		h.resize(5, 2);
		assertThat(h.request(5)).isEqualTo(5);
		assertThat(h.request(1)).isEqualTo(0);
	}

	@Test
	void resize_concurrentWith_requestAndRelease_doesNotDeadlock() throws Exception {
		var h = handler(10, 5);
		int iterations = 200;
		var executor = Executors.newFixedThreadPool(4);
		var startLatch = new CountDownLatch(1);

		Future<?> requester = executor.submit(() -> {
			try {
				startLatch.await();
				for (int i = 0; i < iterations; i++) {
					int got = h.request(1);
					if (got > 0) {
						h.release(got, BackPressureHandler.ReleaseReason.PROCESSED);
					}
				}
			}
			catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			}
		});

		Future<?> resizer = executor.submit(() -> {
			try {
				startLatch.await();
				for (int i = 0; i < 20; i++) {
					h.resize(5 + (i % 6), 2);
					Thread.sleep(1);
				}
			}
			catch (InterruptedException e) {
				Thread.currentThread().interrupt();
			}
		});

		startLatch.countDown();
		requester.get();
		resizer.get();
		executor.shutdown();
		// If we reach here without deadlock or exception, the test passes
	}

}
