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
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;

import java.time.Duration;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Tests for {@link CompositeBackPressureHandler#resize}.
 */
class CompositeBackPressureHandlerResizeTests {

	@Test
	void resize_delegatesToAllChildren() {
		BackPressureHandler child1 = mock(BackPressureHandler.class);
		BackPressureHandler child2 = mock(BackPressureHandler.class);

		CompositeBackPressureHandler composite = CompositeBackPressureHandler.builder().batchSize(5)
				.noPermitsReturnedWaitTimeout(Duration.ofMillis(50)).backPressureHandlers(List.of(child1, child2))
				.build();

		composite.resize(20, 8);

		verify(child1).resize(eq(20), eq(8));
		verify(child2).resize(eq(20), eq(8));
		verifyNoMoreInteractions(child1, child2);
	}

	@Test
	void resize_updatesBatchSizeOnComposite() throws InterruptedException {
		var inner = ConcurrencyLimiterBlockingBackPressureHandler.builder().totalPermits(10).batchSize(5)
				.acquireTimeout(Duration.ofMillis(100)).build();

		CompositeBackPressureHandler composite = CompositeBackPressureHandler.builder().batchSize(5)
				.noPermitsReturnedWaitTimeout(Duration.ofMillis(50)).backPressureHandlers(List.of(inner)).build();

		composite.resize(10, 3);

		// After resize, requestBatch on the composite should return the new batch size
		assertThat(composite.requestBatch()).isEqualTo(3);
	}

}
